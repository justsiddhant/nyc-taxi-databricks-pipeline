# Databricks notebook source
# Lakeflow Spark Declarative Pipelines (formerly Delta Live Tables): Bronze
# Based on the user's training notebooks 11.a, 11.b and 11.c.
# Configure pipeline Spark settings: pipelines.source_path and pipelines.schema_location.

import dlt
from pyspark.sql import functions as F

source_path = spark.conf.get("pipelines.source_path")
schema_location = spark.conf.get("pipelines.schema_location")

@dlt.table(
    name="yellow_bronze_dlt",
    comment="Raw Yellow Taxi records ingested incrementally with Auto Loader"
)
def yellow_bronze_dlt():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("header", "true")
        .load(source_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )
