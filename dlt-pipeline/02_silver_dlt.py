# Databricks notebook source
# Lakeflow Spark Declarative Pipelines: Silver cleaning, expectations and enrichment
# Configure pipeline Spark setting: pipelines.taxi_zones_path.

import dlt
from pyspark.sql import functions as F

zones_path = spark.conf.get("pipelines.taxi_zones_path")

@dlt.table(
    name="yellow_silver_dlt",
    comment="Validated, deduplicated and enriched Yellow Taxi trips"
)
@dlt.expect_or_drop("valid_pickup_timestamp", "tpep_pickup_datetime IS NOT NULL")
@dlt.expect_or_drop("valid_dropoff_timestamp", "tpep_dropoff_datetime IS NOT NULL")
@dlt.expect_or_drop("positive_trip_duration", "tpep_dropoff_datetime > tpep_pickup_datetime")
@dlt.expect_or_drop("positive_fare", "fare_amount > 0 AND total_amount > 0")
@dlt.expect_or_drop("positive_distance", "trip_distance > 0")
def yellow_silver_dlt():
    raw = dlt.read_stream("yellow_bronze_dlt")
    typed = (raw
        .withColumn("VendorID", F.col("VendorID").cast("int"))
        .withColumn("passenger_count", F.col("passenger_count").cast("int"))
        .withColumn("trip_distance", F.col("trip_distance").cast("double"))
        .withColumn("PULocationID", F.col("PULocationID").cast("int"))
        .withColumn("DOLocationID", F.col("DOLocationID").cast("int"))
        .withColumn("fare_amount", F.col("fare_amount").cast("double"))
        .withColumn("tip_amount", F.col("tip_amount").cast("double"))
        .withColumn("total_amount", F.col("total_amount").cast("double"))
        .withColumn("tpep_pickup_datetime", F.to_timestamp("tpep_pickup_datetime"))
        .withColumn("tpep_dropoff_datetime", F.to_timestamp("tpep_dropoff_datetime")))

    valid = (typed
        .filter(F.col("passenger_count") > 0)
        .filter(F.col("PULocationID").isNotNull() & F.col("DOLocationID").isNotNull())
        .dropDuplicates(["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
                         "PULocationID", "DOLocationID", "total_amount", "trip_distance"]))

    featured = (valid
        .withColumn("trip_duration_minutes", (F.col("tpep_dropoff_datetime").cast("long") - F.col("tpep_pickup_datetime").cast("long")) / 60.0)
        .withColumn("trip_speed_mph", F.when(F.col("trip_duration_minutes") > 0, F.col("trip_distance") / (F.col("trip_duration_minutes") / 60.0)))
        .withColumn("tip_percentage", F.when(F.col("fare_amount") > 0, F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2)))
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        .withColumn("day_of_week", F.date_format("tpep_pickup_datetime", "EEEE"))
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("is_peak_hour", F.col("pickup_hour").isin([7, 8, 9, 16, 17, 18, 19])))

    zones = (spark.read.format("csv").option("header", True).option("inferSchema", True).load(zones_path)
        .select(F.col("LocationID").cast("int").alias("LocationID"),
                F.col("Borough").alias("pickup_borough"), F.col("Zone").alias("pickup_zone"),
                F.col("service_zone").alias("pickup_service_zone")))
    pickup = zones
    dropoff = zones.select(F.col("LocationID").alias("dropoff_location_id"),
                           F.col("pickup_borough").alias("dropoff_borough"),
                           F.col("pickup_zone").alias("dropoff_zone"),
                           F.col("pickup_service_zone").alias("dropoff_service_zone"))
    joined = (featured.join(pickup, featured.PULocationID == pickup.LocationID, "left").drop("LocationID")
              .join(dropoff, featured.DOLocationID == dropoff.dropoff_location_id, "left").drop("dropoff_location_id"))
    return joined
