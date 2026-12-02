# Databricks notebook source
# NYC Taxi Data Engineering Pipeline - Silver cleaning and enrichment
# Logic consolidated from the user's 10a Auto Loader multi-hop notebook
# and 08 Medallion Architecture with External Tables notebook.

# COMMAND ----------
from pyspark.sql import functions as F

# COMMAND ----------
dbutils.widgets.text("catalog", "main", "Unity Catalog catalog")
dbutils.widgets.text("schema", "nyc_taxi", "Target schema")
dbutils.widgets.text("taxi_zones_path", "/Volumes/<catalog>/<schema>/<volume>/common/TaxiZones.csv", "TaxiZones.csv path")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
zones_path = dbutils.widgets.get("taxi_zones_path")
spark.sql(f"USE CATALOG `{catalog}`")
spark.sql(f"USE SCHEMA `{schema}`")

# COMMAND ----------
bronze = spark.table("yellow_bronze")
bronze_count = bronze.count()

# COMMAND ----------
# Read taxi zone lookup as a static dimension table.
zones = (spark.read.format("csv").option("header", True).option("inferSchema", True).load(zones_path)
         .select(F.col("LocationID").cast("int").alias("LocationID"),
                 F.col("Borough").alias("pickup_borough_lookup"),
                 F.col("Zone").alias("pickup_zone"),
                 F.col("service_zone").alias("pickup_service_zone")))

# COMMAND ----------
# Normalize types first, then reject records that cannot represent a valid trip.
parsed = (bronze
    .withColumn("VendorID", F.col("VendorID").cast("int"))
    .withColumn("passenger_count", F.col("passenger_count").cast("int"))
    .withColumn("trip_distance", F.col("trip_distance").cast("double"))
    .withColumn("PULocationID", F.col("PULocationID").cast("int"))
    .withColumn("DOLocationID", F.col("DOLocationID").cast("int"))
    .withColumn("fare_amount", F.col("fare_amount").cast("double"))
    .withColumn("tip_amount", F.col("tip_amount").cast("double"))
    .withColumn("total_amount", F.col("total_amount").cast("double"))
    .withColumn("tpep_pickup_datetime", F.to_timestamp("tpep_pickup_datetime"))
    .withColumn("tpep_dropoff_datetime", F.to_timestamp("tpep_dropoff_datetime"))
)

# COMMAND ----------
valid = (parsed
    .filter(F.col("tpep_pickup_datetime").isNotNull())
    .filter(F.col("tpep_dropoff_datetime").isNotNull())
    .filter(F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime"))
    .filter(F.col("passenger_count") > 0)
    .filter(F.col("trip_distance") > 0)
    .filter(F.col("fare_amount") > 0)
    .filter(F.col("total_amount") > 0)
    .filter(F.col("PULocationID").isNotNull() & F.col("DOLocationID").isNotNull())
)

# Remove exact duplicate source records after filtering.
valid = valid.dropDuplicates([
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "PULocationID", "DOLocationID", "total_amount", "trip_distance"
])

# COMMAND ----------
# Feature engineering requested in the project checklist.
enriched = (valid
    .withColumn("trip_duration_minutes",
                (F.col("tpep_dropoff_datetime").cast("long") - F.col("tpep_pickup_datetime").cast("long")) / 60.0)
    .withColumn("trip_speed_mph",
                F.when(F.col("trip_duration_minutes") > 0,
                       F.col("trip_distance") / (F.col("trip_duration_minutes") / 60.0)))
    .withColumn("tip_percentage",
                F.when(F.col("fare_amount") > 0, F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2)))
    .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
    .withColumn("day_of_week", F.date_format("tpep_pickup_datetime", "EEEE"))
    .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
    .withColumn("is_peak_hour", F.col("pickup_hour").isin([7, 8, 9, 16, 17, 18, 19]))
)

# COMMAND ----------
# Join pickup and dropoff zones separately so both trip endpoints are described.
pickup_zones = zones.select("LocationID", "pickup_zone", "pickup_borough_lookup", "pickup_service_zone")
dropoff_zones = zones.select(
    F.col("LocationID").alias("dropoff_location_id"),
    F.col("pickup_zone").alias("dropoff_zone"),
    F.col("pickup_borough_lookup").alias("dropoff_borough"),
    F.col("pickup_service_zone").alias("dropoff_service_zone")
)

silver = (enriched
    .join(pickup_zones, enriched.PULocationID == pickup_zones.LocationID, "left")
    .drop(pickup_zones.LocationID)
    .join(dropoff_zones, enriched.DOLocationID == dropoff_zones.dropoff_location_id, "left")
    .drop("dropoff_location_id")
)

# COMMAND ----------
# Persist the cleaned layer as a managed Delta table.
(silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("yellow_silver"))
silver_count = spark.table("yellow_silver").count()
print(f"Bronze rows: {bronze_count:,}")
print(f"Silver rows: {silver_count:,}")
print(f"Rows removed: {bronze_count - silver_count:,}")
display(spark.table("yellow_silver").limit(10))
