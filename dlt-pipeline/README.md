# Declarative pipeline notes

These three notebooks are intended to be added together as source notebooks to one Lakeflow Spark Declarative Pipeline (formerly Delta Live Tables).

## Pipeline configuration

Set these Spark configuration values in the pipeline settings:

- `pipelines.source_path`: directory containing Yellow Taxi CSV files.
- `pipelines.schema_location`: durable writable path for Auto Loader schema tracking.
- `pipelines.taxi_zones_path`: full path to `TaxiZones.csv`.

Choose a target catalog and a schema separate from the traditional pipeline, such as `nyc_taxi_dlt`.

## Source lineage

The implementation is based on the user's training notebooks:

- `11.a.DLT_Pipeline_TriggeredMode.sql`
- `11.b.DLT_Pipeline_ContinuousMode.sql`
- `11.c.DLT_Pipeline_ContinuousMode_withJoins.sql`

Those training examples used SQL `CREATE OR REFRESH STREAMING LIVE TABLE` / `cloud_files`. This project reorganizes the same concepts into Python DLT table definitions, adds explicit expectations and completes the Silver/Gold layers.

## Compatibility

Databricks now brands the product Lakeflow Spark Declarative Pipelines. This project uses the `dlt` Python interface for compatibility with the training material and many existing workspaces. Check your workspace runtime and current product documentation before running. Pipeline features and permissions vary by workspace/edition.
