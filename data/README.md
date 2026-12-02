# Dataset

This repository includes `sample_trips.csv`, a 100-record sample (plus header) extracted from the Yellow Taxi January 2019 CSV supplied with the original training archive.

The original archive also contains Yellow and Green Taxi monthly files for selected 2019 months and the `TaxiZones.csv` lookup. Do not commit the full dataset archive to GitHub.

For the official public source and current file availability, use the NYC Taxi & Limousine Commission Trip Record Data page: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

The pipeline in this repository is configured for the **Yellow Taxi 2019** field names, including `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `PULocationID`, `DOLocationID`, `fare_amount`, `tip_amount`, and `total_amount`. The supplied `TaxiZones.csv` lookup contains `LocationID`, `Borough`, `Zone`, and `service_zone`.

To run the notebooks, upload the full required source files to a Databricks Unity Catalog Volume (or another supported cloud storage location) and set the notebook widgets to those paths. The sample CSV is for inspection only and is not a substitute for the full source data.
