# NYC Taxi Data Engineering Pipeline on Databricks

An end-to-end portfolio project using the 2019 NYC Yellow Taxi trip-record dataset. The project demonstrates two implementations of the Medallion architecture on Databricks:

1. A traditional PySpark pipeline using Auto Loader, Structured Streaming and Delta tables.
2. A declarative pipeline using the DLT Python API (now part of Lakeflow Spark Declarative Pipelines).

The traditional pipeline feeds an SQL analysis layer and a published Databricks AI/BI dashboard. The declarative implementation provides a separate pipeline with its own target schema.

> **Project status:** Both pipeline implementations have been run in Databricks. The traditional pipeline and dashboard were completed, and the DLT pipeline completed a successful triggered update. Screenshots are included under [`docs/screenshots/`](docs/screenshots/). Counts shown in the DLT graph are rounded UI values from that run, not exact audited counts.

## Architecture

### Traditional PySpark pipeline

![Traditional Bronze Silver Gold architecture](docs/architecture.png)

`Yellow Taxi CSV files → Auto Loader → Bronze Delta table → Silver transformations → Gold aggregations → SQL analysis / AI&BI dashboard`

- **Bronze:** Incrementally ingests CSV files with Auto Loader and records ingestion metadata.
- **Silver:** Casts and validates fields, removes invalid/duplicate trips, derives trip features and enriches pickup/dropoff locations with the taxi-zone lookup.
- **Gold:** Builds analytical aggregates for pickup zones, hours, dates, routes and vendors.
- **Analysis:** SQL queries support demand, revenue, route, vendor and peak/off-peak analysis. A published AI/BI dashboard presents selected results.

### Declarative DLT / Lakeflow pipeline

![DLT architecture](docs/dlt_architecture.png)

The DLT implementation is a separate pipeline targeting `workspace.nyc_taxi_dlt`, so it does not overwrite the traditional pipeline's `workspace.nyc_taxi` tables.

- **Bronze:** `yellow_bronze_dlt` uses Auto Loader (`cloudFiles`) to ingest Yellow Taxi CSV files incrementally.
- **Silver:** `yellow_silver_dlt` applies type conversions, deduplication, derived features, taxi-zone enrichment and data-quality expectations.
- **Gold:** Four materialized outputs provide revenue/trip summaries by zone, hour and day, plus busiest pickup/dropoff routes.

## Technology stack

- Databricks Free Edition / Serverless compute (workspace-dependent availability)
- Apache Spark and PySpark
- Spark SQL
- Auto Loader (`cloudFiles`)
- Structured Streaming
- Delta Lake
- Unity Catalog and Volumes
- DLT Python API / Lakeflow Spark Declarative Pipelines
- Databricks AI/BI Dashboards

## Dataset

The project focuses on selected **2019 NYC Yellow Taxi** trip records and the taxi-zone lookup (`TaxiZones.csv`). The repository includes a 100-row sample for inspection only; it is not the pipeline input. The full source CSV files were uploaded to a Unity Catalog Volume in the Databricks workspace and are intentionally not included in this repository.

Official source: [NYC Taxi & Limousine Commission — Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

See [`data/README.md`](data/README.md) for sample-data details and the expected source columns.

## Repository layout

```text
nyc-taxi-databricks-pipeline/
├── README.md
├── .gitignore
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 01_bronze_ingestion.html
│   ├── 02_silver_cleaning_transformations.py
│   ├── 02_silver_cleaning_transformations.html
│   ├── 03_gold_aggregations.py
│   ├── 03_gold_aggregations.html
│   └── 04_analysis_and_dashboard.sql
├── dlt-pipeline/
│   ├── 01_bronze_dlt.py
│   ├── 02_silver_dlt.py
│   ├── 03_gold_dlt.py
│   └── README.md
├── docs/
│   ├── architecture.png
│   ├── dlt_architecture.png
│   └── screenshots/
└── data/
    ├── README.md
    └── sample_trips.csv
```

## Traditional pipeline: implementation and run order

Run the notebooks in this order after uploading the source files and configuring the paths for your workspace:

1. `notebooks/01_bronze_ingestion.py` — reads Yellow Taxi CSV files with Auto Loader and writes `workspace.nyc_taxi.yellow_bronze`.
2. `notebooks/02_silver_cleaning_transformations.py` — reads Bronze, cleans and enriches the records, and writes `workspace.nyc_taxi.yellow_silver`.
3. `notebooks/03_gold_aggregations.py` — creates the Gold tables listed below.
4. `notebooks/04_analysis_and_dashboard.sql` — runs the analysis queries used for Databricks visualizations and the dashboard.

Traditional Gold tables:

- `gold_revenue_trips_by_zone`
- `gold_revenue_trips_by_hour`
- `gold_revenue_trips_by_day`
- `gold_busiest_routes`
- `gold_metrics_by_vendor`

The notebook exports are included as `.py` files for source review and `.html` files with notebook output for the first three stages.

## DLT / Lakeflow pipeline: configuration and run order

Create an ETL pipeline and add all three Python files in `dlt-pipeline/` as source files. Configure the pipeline's target catalog as `workspace` and target schema as `nyc_taxi_dlt`. Use Triggered mode for a finite update.

Set these pipeline Spark configuration values, adapting the paths if your Volume differs:

| Configuration key | Example value |
|---|---|
| `pipelines.source_path` | `/Volumes/workspace/nyc_taxi/nyc_taxi_files/yellow/` |
| `pipelines.schema_location` | `/Volumes/workspace/nyc_taxi/nyc_taxi_files/dlt_schema/yellow_bronze/` |
| `pipelines.taxi_zones_path` | `/Volumes/workspace/nyc_taxi/nyc_taxi_files/lookup/TaxiZones.csv` |

Replace the final lookup filename with the exact filename in your Volume. The schema-tracking path must be writable and durable.

DLT output tables:

- `yellow_bronze_dlt`
- `yellow_silver_dlt`
- `gold_revenue_trips_by_zone_dlt`
- `gold_revenue_trips_by_hour_dlt`
- `gold_revenue_trips_by_day_dlt`
- `gold_busiest_routes_dlt`

The Silver layer declares expectations for valid pickup/dropoff timestamps, positive trip duration, positive fare/total amount and positive distance. Review the pipeline event log for expectation metrics when reproducing the run.

## Observed DLT run

The successful pipeline graph screenshot displays rounded output counts of approximately:

| Dataset | Displayed output |
|---|---:|
| `yellow_bronze_dlt` | 130K |
| `yellow_silver_dlt` | 126K |
| Daily Gold output | 14 |
| Zone Gold output | 223 |
| Hourly Gold output | 23 |
| Busiest-routes Gold output | 9.6K |

These are the values displayed in the captured Databricks pipeline graph. They are rounded and should not be treated as exact row counts.

## Dashboard

The published Databricks AI/BI dashboard includes views for:

- Revenue by pickup zone
- Hourly demand and revenue
- Daily trip trends
- Busiest pickup/dropoff routes
- Vendor performance

Dashboard screenshots are available in `docs/screenshots/` (`32_dashboard.png` through `37_dashboard_vendor_performance.png`). The SQL source queries are in `notebooks/04_analysis_and_dashboard.sql`.

## Evidence and screenshots

The `docs/screenshots/` folder contains screenshots of the traditional Bronze, Silver and Gold stages, SQL analysis, the published dashboard, and the DLT pipeline. The three DLT evidence screenshots are:

- `25_dlt_pipeline_tables.png` — DLT output tables
- `26_dlt_pipeline_performance.png` — pipeline performance view
- `27_dlt_pipeline_graph.png` — end-to-end lineage graph

## Reproducing the project

1. Create or select a Databricks workspace with access to Unity Catalog, a writable Volume and the required pipeline features.
2. Download the required 2019 Yellow Taxi CSV files and `TaxiZones.csv` from the official TLC source.
3. Upload the full source files to a Volume. Do not use `data/sample_trips.csv` as the full pipeline input.
4. Import the traditional notebooks from `notebooks/`, set their catalog/schema/Volume paths, and run them in order.
5. Create the AI/BI dashboard from the analysis datasets and publish it.
6. Create a separate ETL pipeline for the DLT files, set the three Spark configuration values above, select the `workspace.nyc_taxi_dlt` target, and run a triggered update.
7. Compare the resulting tables and inspect the pipeline graph and event log.

Exact UI labels, permissions and feature availability can vary by Databricks edition and workspace configuration.

## Data and security notes

- The full taxi dataset is not included; only a 100-row sample is committed.
- Do not commit access tokens, credentials, private workspace identifiers, personal email addresses, or employer/client data.
- `.gitignore` excludes common local artifacts and secrets. Review files before publishing to GitHub.
- The project uses example Volume paths; update them for your own Databricks workspace.


## Workflow Orchestration and Scheduling

The project uses Databricks Lakeflow Jobs to automate the execution of the NYC Taxi DLT pipeline.

### Job Configuration
- Job: NYC Taxi DLT Scheduled Workflow
- Task: run_nyc_taxi_dlt
- Task type: Pipeline
- Pipeline: NYC Taxi DLT Pipeline
- Trigger: Scheduled execution

### Execution Flow
1. The scheduled job triggers the DLT pipeline.
2. Bronze ingests source Yellow Taxi CSV files using Auto Loader.
3. Silver performs data cleaning, validation and enrichment.
4. Gold generates analytical aggregations.
5. Job execution status and pipeline performance can be monitored through Databricks.

### Monitoring
Screenshots of the job configuration, successful execution and task details are available under `docs/screenshots/`.

The workflow was also manually triggered and successfully executed during project validation.
