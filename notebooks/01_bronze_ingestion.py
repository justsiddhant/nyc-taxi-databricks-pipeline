# Databricks notebook source
# NYC Taxi Data Engineering Pipeline - Bronze ingestion
# Based on the user's training notebooks:
# 10a.MultiHopWithAutoLoader_Implementation and 10.AutoLoader_Implementation
#
# Configure source_path to a directory containing the Yellow Taxi CSV files
# and checkpoint/schema paths in a durable Unity Catalog Volume or cloud location.

# COMMAND ----------
from pyspark.sql import functions as F

# COMMAND ----------
# Widgets make the notebook portable across workspaces.
dbutils.widgets.text("source_path", "/Volumes/<catalog>/<schema>/<volume>/yellow/", "Yellow CSV source directory")
dbutils.widgets.text("catalog", "main", "Unity Catalog catalog")
dbutils.widgets.text("schema", "nyc_taxi", "Target schema")
dbutils.widgets.text("volume_path", "/Volumes/<catalog>/<schema>/<volume>", "Durable volume root")

source_path = dbutils.widgets.get("source_path")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
volume_path = dbutils.widgets.get("volume_path")

# COMMAND ----------
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{schema}`")
spark.sql(f"USE CATALOG `{catalog}`")
spark.sql(f"USE SCHEMA `{schema}`")

# COMMAND ----------
# Auto Loader incrementally discovers new CSV files. Explicit schema hints
# avoid treating numeric fields as strings when source files are inferred.
raw_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .option("cloudFiles.schemaLocation", f"{volume_path}/_schemas/yellow_bronze")
    .option("header", "true")
    .load(source_path)
)

# COMMAND ----------
bronze_stream = (
    raw_stream
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

# COMMAND ----------
# availableNow processes all currently available files and then terminates.
# This is suitable for a scheduled batch-style Databricks Job.
bronze_query = (
    bronze_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{volume_path}/_checkpoints/yellow_bronze")
    .trigger(availableNow=True)
    .toTable("yellow_bronze")
)
bronze_query.awaitTermination()

# COMMAND ----------
display(spark.table("yellow_bronze").limit(10))
print("Bronze row count:", spark.table("yellow_bronze").count())
print("Bronze schema:")
spark.table("yellow_bronze").printSchema()
