# Databricks notebook source
# NYC Taxi Data Engineering Pipeline - Gold business aggregates
# Extends the zone/vendor and fare aggregations demonstrated in the
# user's 10a Auto Loader and 09.b Structured Streaming notebooks.

# COMMAND ----------
from pyspark.sql import functions as F

# COMMAND ----------
dbutils.widgets.text("catalog", "main", "Unity Catalog catalog")
dbutils.widgets.text("schema", "nyc_taxi", "Target schema")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"USE CATALOG `{catalog}`")
spark.sql(f"USE SCHEMA `{schema}`")
silver = spark.table("yellow_silver")

# COMMAND ----------
# Revenue and trip volume by pickup zone.
zone_metrics = (silver.groupBy("pickup_borough_lookup", "pickup_zone")
    .agg(F.count("*").alias("total_trips"),
         F.round(F.sum("total_amount"), 2).alias("total_revenue"),
         F.round(F.avg("total_amount"), 2).alias("avg_fare"),
         F.sum("passenger_count").alias("total_passengers"),
         F.round(F.sum("trip_distance"), 2).alias("total_distance_miles")))
zone_metrics.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_revenue_trips_by_zone")

# COMMAND ----------
# Revenue and trips by pickup hour.
hour_metrics = (silver.groupBy("pickup_hour")
    .agg(F.count("*").alias("total_trips"),
         F.round(F.sum("total_amount"), 2).alias("total_revenue"),
         F.round(F.avg("total_amount"), 2).alias("avg_revenue_per_trip"))
    .orderBy("pickup_hour"))
hour_metrics.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_revenue_trips_by_hour")

# COMMAND ----------
# Daily revenue and trip counts.
day_metrics = (silver.groupBy("pickup_date")
    .agg(F.count("*").alias("total_trips"),
         F.round(F.sum("total_amount"), 2).alias("total_revenue"),
         F.sum("passenger_count").alias("total_passengers"))
    .orderBy("pickup_date"))
day_metrics.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_revenue_trips_by_day")

# COMMAND ----------
# Most frequently used pickup-to-dropoff routes.
route_metrics = (silver.groupBy("pickup_zone", "dropoff_zone")
    .agg(F.count("*").alias("total_trips"),
         F.round(F.sum("total_amount"), 2).alias("total_revenue"),
         F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_minutes"))
    .orderBy(F.desc("total_trips")))
route_metrics.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_busiest_routes")

# COMMAND ----------
# Vendor-level metrics preserve the type of aggregation used in the training work.
vendor_metrics = (silver.groupBy("VendorID")
    .agg(F.count("*").alias("total_trips"),
         F.sum("passenger_count").alias("total_passengers"),
         F.round(F.sum("total_amount"), 2).alias("total_revenue"),
         F.round(F.avg("total_amount"), 2).alias("avg_revenue_per_trip"),
         F.round(F.sum("trip_distance"), 2).alias("total_trip_distance")))
vendor_metrics.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_metrics_by_vendor")

# COMMAND ----------
for table_name in ["gold_revenue_trips_by_zone", "gold_revenue_trips_by_hour", "gold_revenue_trips_by_day", "gold_busiest_routes", "gold_metrics_by_vendor"]:
    print(f"{table_name}: {spark.table(table_name).count():,} aggregate rows")

display(spark.table("gold_revenue_trips_by_zone").orderBy(F.desc("total_trips")).limit(10))
