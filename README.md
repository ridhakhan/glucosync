# GlucoSync

**A personal diabetes intelligence platform built on Databricks.**

GlucoSync unifies fragmented health data from continuous glucose monitors, insulin pumps, and wearable devices to uncover personalized cross-device health insights.
<img width="1304" height="690" alt="image" src="https://github.com/user-attachments/assets/08add3da-0e0e-4983-a637-fafbbef564dd" />

## Motivation

As someone who has lived with type 1 diabetes since childhood, I interact with multiple health technology platforms every day. While each platform provides valuable insights independently, understanding relationships between glucose, insulin, sleep, recovery, and physical activity requires integrating data across disconnected ecosystems.

GlucoSync explores how a unified data intelligence platform can address this problem.

## Project Overview

| Metric | Scale |
|---|---:|
| Source records | 33,251 |
| Device ecosystems | 3 |
| Source tables | 6 |
| Relationships analyzed | 9 |
| Maximum overlapping analysis period | 53 days |

## Data Sources

- **Dexcom G7:** Continuous glucose measurements
- **Tandem t:slim X2:** Insulin delivery, recorded carbohydrates, and pump-recorded glucose
- **WHOOP:** Sleep, recovery, heart rate variability, and physical strain

## Technology Stack

- Databricks
- Apache Spark / PySpark
- Delta Lake
- Unity Catalog
- Databricks SQL
- Databricks AI/BI Dashboards
- Genie Code

## Architecture

The platform implements a three-layer medallion architecture.

### Bronze — Data Ingestion

- Ingest heterogeneous device exports into six Delta tables.
- Preserve original timestamps and source metadata.
- Store raw datasets using Unity Catalog volumes.

### Silver — Transformation and Data Quality

- Normalize schemas and data types.
- Deduplicate glucose readings.
- Validate cross-device timestamp alignment.
- Apply provisional timestamp corrections.
- Flag ambiguous records.
- Aggregate daily health metrics.

### Gold — Health Intelligence

- Unify daily metrics across three device ecosystems.
- Calculate Pearson correlations between health variables.
- Track sample sizes and data coverage.
- Generate human-readable statistical observations.
- Serve analytical datasets to an interactive dashboard.

## Engineering Challenge: Temporal Reconciliation

During development, I encountered a real-world data quality issue: an insulin pump clock remained configured to Australian time after international travel, introducing a 19-hour timestamp discrepancy.

I implemented a cross-device validation mechanism that:

1. Tests candidate timestamp offsets.
2. Compares pump-recorded glucose against Dexcom reference readings.
3. Calculates exact-match rates across candidate offsets.
4. Applies provisional correction rules to high-confidence dates.
5. Flags ambiguous dates for further investigation.

On multiple observed days, applying the appropriate timestamp correction improved glucose matching from approximately 0% to 100%.

## Interactive Dashboard

The Databricks AI/BI dashboard includes:

- Daily glucose trends
- Estimated time in range
- Sleep and recovery analytics
- Heart rate variability
- Cross-device correlation analysis
- Automatically generated statistical observations
- Timestamp reconciliation and data quality metrics
- Interactive date filtering

## Current Capabilities

- Multi-source batch ingestion
- Persistent Delta Lake storage
- Cross-device timestamp validation
- Unified daily health analytics
- Exploratory statistical analysis
- Automated rule-based insight generation
- Interactive dashboard visualization

## Repository Contents

- Python notebook: PySpark ingestion, transformation, validation, and analytics pipeline.
- Dashboard JSON: Exported Databricks AI/BI dashboard configuration.

## Roadmap

- Automated device API integrations
- Incremental ingestion
- Scheduled data pipelines
- Event-level timestamp reconciliation
- Improved data completeness validation
- Exercise-specific glucose response analysis
- Multivariate statistical analysis
- Personalized anomaly detection
- Mobile application interface

## Privacy and Limitations

Personal health records are intentionally excluded from this repository. The prototype was developed using privately stored device exports.

The source code and dashboard configuration demonstrate the implementation but require compatible datasets to reproduce the analysis.

Current findings represent exploratory associations rather than causal conclusions. Insulin data completeness, timestamp alignment, and potential confounding variables require further validation.

GlucoSync is a personal engineering project, not a medical device or insulin dosing recommendation system.
