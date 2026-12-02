-- Databricks notebook source
-- NYC Taxi Data Engineering Pipeline - Analysis and dashboard queries
-- Run after notebooks 01, 02 and 03. Create Databricks visualizations
-- from the result sets and pin them to a SQL dashboard.

-- COMMAND ----------
-- Top pickup zones by trip volume
SELECT pickup_borough_lookup AS borough, pickup_zone, total_trips,
       total_revenue, avg_fare, total_passengers
FROM gold_revenue_trips_by_zone
ORDER BY total_trips DESC
LIMIT 15;

-- COMMAND ----------
-- Revenue and demand by hour of day
SELECT pickup_hour, total_trips, total_revenue, avg_revenue_per_trip
FROM gold_revenue_trips_by_hour
ORDER BY pickup_hour;

-- COMMAND ----------
-- Daily trip volume and revenue trend
SELECT pickup_date, total_trips, total_revenue, total_passengers
FROM gold_revenue_trips_by_day
ORDER BY pickup_date;

-- COMMAND ----------
-- Busiest pickup-to-dropoff routes
SELECT pickup_zone, dropoff_zone, total_trips,
       total_revenue, avg_duration_minutes
FROM gold_busiest_routes
ORDER BY total_trips DESC
LIMIT 20;

-- COMMAND ----------
-- Vendor comparison
SELECT VendorID, total_trips, total_passengers,
       total_revenue, avg_revenue_per_trip, total_trip_distance
FROM gold_metrics_by_vendor
ORDER BY total_revenue DESC;

-- COMMAND ----------
-- Peak versus non-peak demand
SELECT CASE WHEN is_peak_hour THEN 'Peak' ELSE 'Off-peak' END AS period,
       COUNT(*) AS total_trips,
       ROUND(SUM(total_amount), 2) AS total_revenue,
       ROUND(AVG(trip_duration_minutes), 2) AS avg_duration_minutes
FROM yellow_silver
GROUP BY CASE WHEN is_peak_hour THEN 'Peak' ELSE 'Off-peak' END;
