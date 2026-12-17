# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql import types as T

spark.conf.set("spark.sql.session.timeZone", "UTC")

catalog = spark.sql(
    "SELECT current_catalog()"
).first()[0]

print(f"Active catalog: {catalog}")

for layer in ["bronze", "silver", "gold"]:
    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS "
        f"`{catalog}`.glucosync_{layer}"
    )

print("GlucoSync environment initialized!")

# COMMAND ----------

spark.sql("""
    CREATE VOLUME IF NOT EXISTS
    workspace.glucosync_bronze.raw_files
""")

raw_path = "/Volumes/workspace/glucosync_bronze/raw_files"

print(f"Storage volume created: {raw_path}")

# COMMAND ----------

display(spark.sql("""
    SHOW SCHEMAS IN workspace
"""))

# COMMAND ----------

files = [
    "whoop_cycles",
    "whoop_workouts",
    "dexcom_glucose",
    "tandem_bolus",
    "tandem_cgm",
    "tandem_basal"
]

for name in files:

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(f"{raw_path}/{name}.csv")
    )

    df = (
        df.withColumn("ingested_at", F.current_timestamp())
          .withColumn("source_file", F.lit(f"{name}.csv"))
          .withColumn("data_origin", F.lit("device_export"))
    )

    table = f"workspace.glucosync_bronze.{name}"

    df.write.format("delta") \
        .mode("overwrite") \
        .saveAsTable(table)

    print(f"{name}: {df.count()} records ingested")

print("Bronze ingestion complete!")

# COMMAND ----------

display(spark.sql("""
    SHOW TABLES IN workspace.glucosync_bronze
"""))

# COMMAND ----------

bronze = "workspace.glucosync_bronze"
silver = "workspace.glucosync_silver"
gold = "workspace.glucosync_gold"

dex = (
    spark.table(f"{bronze}.dexcom_glucose")
    .select(
        F.to_timestamp(
            "timestamp_yyyy_mm_ddthh_mm_ss"
        ).alias("dex_time"),
        F.expr(
            "try_cast(glucose_value_mg_dl AS DOUBLE)"
        ).alias("dex_glucose")
    )
    .dropna()
    .dropDuplicates(["dex_time", "dex_glucose"])
)

pump = (
    spark.table(f"{bronze}.tandem_cgm")
    .select(
        F.to_timestamp("event_date_time").alias("pump_time"),
        F.expr(
            "try_cast(readings_mg_dl AS DOUBLE)"
        ).alias("pump_glucose")
    )
    .dropna()
    .dropDuplicates(["pump_time", "pump_glucose"])
)

# Test both clock settings
candidates = (
    pump.withColumn(
        "offset_hours",
        F.explode(F.array(F.lit(0), F.lit(-19)))
    )
    .withColumn(
        "candidate_time",
        F.expr(
            "timestampadd(HOUR, offset_hours, pump_time)"
        )
    )
)

matched = candidates.join(
    dex,
    F.abs(
        F.col("candidate_time").cast("long")
        - F.col("dex_time").cast("long")
    ) <= 150,
    "left"
)

# Count a reading as matched if glucose values agree
per_reading = (
    matched.groupBy(
        "pump_time", "pump_glucose", "offset_hours"
    )
    .agg(
        F.max(
            F.when(
                F.col("pump_glucose") == F.col("dex_glucose"),
                1
            ).otherwise(0)
        ).alias("exact_match")
    )
)

validation = (
    per_reading
    .withColumn("export_date", F.to_date("pump_time"))
    .groupBy("export_date", "offset_hours")
    .agg(
        F.count("*").alias("readings"),
        F.sum("exact_match").alias("matched_readings"),
        F.round(
            F.avg("exact_match") * 100, 1
        ).alias("match_rate_pct")
    )
)

validation.write.format("delta").mode("overwrite").saveAsTable(
    f"{silver}.clock_validation"
)

display(
    validation.orderBy("export_date", "offset_hours")
)

# COMMAND ----------

clock_comparison = (
    validation.groupBy("export_date")
    .pivot("offset_hours", [0, -19])
    .agg(F.first("match_rate_pct"))
    .withColumnRenamed("0", "original_match_pct")
    .withColumnRenamed("-19", "corrected_match_pct")
    .orderBy("export_date")
)

display(clock_comparison)

# COMMAND ----------

clock_rules = (
    clock_comparison
    .withColumn(
        "offset_hours",
        F.when(
            F.col("original_match_pct") >= 90, 0
        ).when(
            F.col("corrected_match_pct") >= 90, -19
        )
    )
    .withColumn(
        "validation_status",
        F.when(
            F.col("offset_hours").isNull(),
            "needs_review"
        ).otherwise("validated")
    )
)

clock_rules.write.format("delta").mode("overwrite").saveAsTable(
    f"{silver}.clock_rules"
)

display(clock_rules)

# COMMAND ----------

def correct_pump_clock(df, timestamp_col):

    df = df.withColumn(
        "original_timestamp",
        F.to_timestamp(timestamp_col)
    ).withColumn(
        "export_date",
        F.to_date("original_timestamp")
    )

    return (
        df.join(
            clock_rules.select(
                "export_date",
                "offset_hours",
                "validation_status"
            ),
            "export_date",
            "left"
        )
        .withColumn(
            "corrected_timestamp",
            F.expr("""
                timestampadd(
                    HOUR,
                    offset_hours,
                    original_timestamp
                )
            """)
        )
        .withColumn(
            "date",
            F.to_date("corrected_timestamp")
        )
    )

bolus = correct_pump_clock(
    spark.table(f"{bronze}.tandem_bolus"),
    "completion_date_time"
)

for col in [
    "carb_size",
    "insulin_delivered",
    "food_delivered",
    "correction_delivered"
]:
    bolus = bolus.withColumn(
        col, F.expr(f"try_cast({col} AS DOUBLE)")
    )

basal = correct_pump_clock(
    spark.table(f"{bronze}.tandem_basal"),
    "event_date_time"
).withColumn(
    "commanded_basal_dose_units_of_insulin",
    F.expr("""
        try_cast(
            commanded_basal_dose_units_of_insulin
            AS DOUBLE
        )
    """)
)

for name, df in [
    ("bolus_clean", bolus),
    ("basal_clean", basal)
]:
    df.write.format("delta").mode("overwrite").saveAsTable(
        f"{silver}.{name}"
    )
    print(f"Created {name}")

display(
    bolus.groupBy("validation_status").count()
)

# COMMAND ----------

glucose_daily = (
    dex
    .filter(F.col("dex_glucose").between(40, 400))
    .withColumn("date", F.to_date("dex_time"))
    .groupBy("date")
    .agg(
        F.count("*").alias("glucose_readings"),

        F.round(
            F.avg("dex_glucose"), 1
        ).alias("avg_glucose"),

        F.round(
            F.stddev("dex_glucose"), 1
        ).alias("glucose_sd"),

        F.round(
            F.avg(
                F.when(
                    F.col("dex_glucose").between(70, 180),
                    1
                ).otherwise(0)
            ) * 100, 1
        ).alias("time_in_range_pct"),

        F.round(
            F.avg(
                F.when(F.col("dex_glucose") < 70, 1)
                .otherwise(0)
            ) * 100, 1
        ).alias("below_range_pct"),

        F.round(
            F.avg(
                F.when(F.col("dex_glucose") > 180, 1)
                .otherwise(0)
            ) * 100, 1
        ).alias("above_range_pct")
    )
    .withColumn(
        "coverage_pct",
        F.round(
            F.col("glucose_readings") / 288 * 100, 1
        )
    )
)

glucose_daily.write.format("delta").mode("overwrite").saveAsTable(
    f"{silver}.glucose_daily"
)

display(glucose_daily.orderBy("date"))

# COMMAND ----------

whoop = (
    spark.table(f"{bronze}.whoop_cycles")
    .withColumn(
        "date",
        F.to_date(F.substring("wake_onset", 1, 10))
    )
    .select(
        "date",
        F.expr(
            "try_cast(asleep_duration_min AS DOUBLE)"
        ).alias("sleep_minutes"),
        F.expr(
            "try_cast(heart_rate_variability_ms AS DOUBLE)"
        ).alias("hrv"),
        F.expr(
            "try_cast(recovery_score AS DOUBLE)"
        ).alias("recovery"),
        F.expr(
            "try_cast(day_strain AS DOUBLE)"
        ).alias("strain")
    )
    .filter(F.col("date").isNotNull())
    .dropDuplicates()
)

whoop_daily = (
    whoop.groupBy("date")
    .agg(
        F.max("sleep_minutes").alias("sleep_minutes"),
        F.avg("hrv").alias("hrv"),
        F.avg("recovery").alias("recovery"),
        F.max("strain").alias("strain")
    )
    .withColumn(
        "sleep_hours",
        F.round(F.col("sleep_minutes") / 60, 2)
    )
)

whoop_daily.write.format("delta").mode("overwrite").saveAsTable(
    f"{silver}.whoop_daily"
)

display(whoop_daily.orderBy("date"))

# COMMAND ----------

bolus_daily = (
    bolus
    .filter(F.col("validation_status") == "validated")
    .filter(F.col("date").isNotNull())
    .groupBy("date")
    .agg(
        F.round(
            F.sum("insulin_delivered"), 2
        ).alias("bolus_insulin_units"),
        F.round(
            F.sum("carb_size"), 1
        ).alias("recorded_carbs_g"),
        F.round(
            F.sum("food_delivered"), 2
        ).alias("food_insulin_units"),
        F.round(
            F.sum("correction_delivered"), 2
        ).alias("correction_insulin_units"),
        F.count("*").alias("bolus_events")
    )
)

basal_daily = (
    basal
    .filter(F.col("validation_status") == "validated")
    .filter(F.col("date").isNotNull())
    .groupBy("date")
    .agg(
        F.round(
            F.sum("commanded_basal_dose_units_of_insulin"),
            2
        ).alias("commanded_basal_units"),
        F.count("*").alias("basal_records")
    )
)

insulin_daily = bolus_daily.join(
    basal_daily, "date", "full_outer"
)

insulin_daily.write.format("delta").mode("overwrite").saveAsTable(
    f"{silver}.insulin_daily"
)

display(insulin_daily.orderBy("date"))

# COMMAND ----------

daily_health = (
    glucose_daily
    .join(whoop_daily, "date", "full_outer")
    .join(insulin_daily, "date", "full_outer")
    .withColumn(
        "has_all_sources",
        F.col("avg_glucose").isNotNull()
        & F.col("sleep_hours").isNotNull()
        & F.col("bolus_insulin_units").isNotNull()
    )
    .withColumn(
        "glucose_cv_pct",
        F.round(
            F.col("glucose_sd")
            / F.col("avg_glucose") * 100,
            1
        )
    )
)

daily_health.write.format("delta").mode("overwrite").saveAsTable(
    f"{gold}.daily_health"
)

display(daily_health.orderBy("date"))

# COMMAND ----------

analysis_df = daily_health.filter(
    F.col("coverage_pct").between(80, 105)
)

pairs = [
    ("sleep_hours", "avg_glucose"),
    ("sleep_hours", "time_in_range_pct"),
    ("sleep_hours", "glucose_cv_pct"),
    ("hrv", "avg_glucose"),
    ("hrv", "glucose_cv_pct"),
    ("recovery", "time_in_range_pct"),
    ("strain", "avg_glucose"),
    ("sleep_hours", "bolus_insulin_units"),
    ("recorded_carbs_g", "bolus_insulin_units")
]

results = []

for x, y in pairs:

    valid = analysis_df.select(x, y).dropna()

    stats = valid.agg(
        F.count("*").alias("n"),
        F.corr(x, y).alias("r")
    ).first()

    n = stats["n"]
    r = stats["r"]

    if r is None or n < 3:
        continue

    results.append((
        x,
        y,
        n,
        round(float(r), 3),
        "Positive" if r > 0 else "Negative",
        "Limited sample" if n < 20 else "Exploratory"
    ))

insights = spark.createDataFrame(
    results,
    """
    metric_a STRING,
    metric_b STRING,
    sample_days LONG,
    correlation DOUBLE,
    direction STRING,
    evidence_status STRING
    """
)

insights = insights.withColumn(
    "absolute_correlation",
    F.abs("correlation")
)

insights.write.format("delta").mode("overwrite").saveAsTable(
    f"{gold}.health_correlations"
)

display(
    insights.orderBy(
        F.desc("absolute_correlation")
    )
)

# COMMAND ----------

metric_names = {
    "sleep_hours": "Sleep duration",
    "avg_glucose": "Average glucose",
    "glucose_cv_pct": "Glucose variability",
    "time_in_range_pct": "Time in range",
    "hrv": "Heart rate variability",
    "recovery": "Recovery score",
    "strain": "Daily strain",
    "bolus_insulin_units": "Bolus insulin",
    "recorded_carbs_g": "Recorded carbohydrates"
}

observations = []

for row in insights.orderBy(
    F.desc("absolute_correlation")
).collect():

    a = metric_names[row.metric_a]
    b = metric_names[row.metric_b]

    r = row.correlation
    n = row.sample_days

    if abs(r) >= 0.6:
        strength = "relatively strong"
    elif abs(r) >= 0.3:
        strength = "moderate"
    elif abs(r) >= 0.1:
        strength = "weak"
    else:
        strength = "minimal"

    direction = "positive" if r > 0 else "negative"

    observation = (
        f"{a} showed a {strength} {direction} "
        f"association with {b.lower()} "
        f"across {n} observed days "
        f"(r = {r:.3f})."
    )

    observations.append((
        a,
        b,
        n,
        float(r),
        strength,
        observation,
        "Exploratory association; not causal."
    ))

briefing = spark.createDataFrame(
    observations,
    """
    primary_metric STRING,
    secondary_metric STRING,
    sample_days LONG,
    correlation DOUBLE,
    strength STRING,
    observation STRING,
    disclaimer STRING
    """
)

briefing.write.format("delta").mode("overwrite").saveAsTable(
    f"{gold}.personal_insights"
)

display(briefing)