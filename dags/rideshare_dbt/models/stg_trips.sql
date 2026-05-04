/*
    This is a Staging Model.
    Its job is to pull from the external Data Lake table, 
    enforce strict data types, and rename columns for clarity.
*/

WITH raw_ext_trips AS (
    -- In production, we'd use a sources.yml file, but for now we query the table directly
    SELECT * FROM `rideshare-pipeline-proj.rideshare_analytics.ext_processed_trips`
)

SELECT 
    -- IDs
    CAST(trip_id AS STRING) AS trip_id,
    CAST(driver_id AS STRING) AS driver_id,
    CAST(passenger_id AS STRING) AS passenger_id,
    
    -- Locations
    CAST(pickup_location AS STRING) AS pickup_location,
    CAST(dropoff_location AS STRING) AS dropoff_location,
    
    -- Metrics
    CAST(fare_amount AS FLOAT64) AS fare_amount,
    CAST(trip_distance_km AS FLOAT64) AS trip_distance_km,
    CAST(fare_per_km AS FLOAT64) AS fare_per_km,
    
    -- Dimensions & Timestamps
    CAST(status AS STRING) AS trip_status,
    CAST(timestamp AS TIMESTAMP) AS trip_timestamp

FROM raw_ext_trips