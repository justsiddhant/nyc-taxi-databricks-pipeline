# Databricks notebook source
# Lakeflow Spark Declarative Pipelines: Gold business aggregates

import dlt
from pyspark.sql import functions as F

@dlt.table(name="gold_revenue_trips_by_zone_dlt", comment="Trip volume and revenue by pickup zone")
def gold_revenue_trips_by_zone_dlt():
    return (dlt.read("yellow_silver_dlt").groupBy("pickup_borough", "pickup_zone")
        .agg(F.count("*").alias("total_trips"), F.round(F.sum("total_amount"), 2).alias("total_revenue"),
             F.round(F.avg("total_amount"), 2).alias("avg_total_amount")))

@dlt.table(name="gold_revenue_trips_by_hour_dlt", comment="Trip volume and revenue by pickup hour")
def gold_revenue_trips_by_hour_dlt():
    return (dlt.read("yellow_silver_dlt").groupBy("pickup_hour")
        .agg(F.count("*").alias("total_trips"), F.round(F.sum("total_amount"), 2).alias("total_revenue")))

@dlt.table(name="gold_revenue_trips_by_day_dlt", comment="Trip volume and revenue by pickup date")
def gold_revenue_trips_by_day_dlt():
    return (dlt.read("yellow_silver_dlt").groupBy("pickup_date")
        .agg(F.count("*").alias("total_trips"), F.round(F.sum("total_amount"), 2).alias("total_revenue")))

@dlt.table(name="gold_busiest_routes_dlt", comment="Most frequently travelled pickup and dropoff zone pairs")
def gold_busiest_routes_dlt():
    return (dlt.read("yellow_silver_dlt").groupBy("pickup_zone", "dropoff_zone")
        .agg(F.count("*").alias("total_trips"), F.round(F.sum("total_amount"), 2).alias("total_revenue"))
        .orderBy(F.desc("total_trips")))
