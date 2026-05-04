import os
import glob
import logging
from datetime import datetime
from google.cloud import storage
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, round, when, explode

# Setup Logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("SparkProcessor")

# Configuration
RAW_BUCKET = "rideshare-raw-lake-9988"       # <-- Replace with your raw bucket
PROCESSED_BUCKET = "rideshare-processed-zone-9988" # <-- Replace with your new processed bucket

# We will use today's date to find the right partition
now = datetime.now()
partition_path = f"year={now.year}/month={now.strftime('%m')}/day={now.strftime('%d')}"

def download_raw_data():
    """Downloads today's raw JSON from GCS to a local temp folder."""
    logger.info("Downloading raw data from GCS...")
    client = storage.Client()
    bucket = client.bucket(RAW_BUCKET)
    blob = bucket.blob(f"raw_trips/{partition_path}/trips.json")
    
    os.makedirs(f"tmp/raw/{partition_path}", exist_ok=True)
    local_path = f"tmp/raw/{partition_path}/trips.json"
    
    blob.download_to_filename(local_path)
    logger.info(f"Downloaded to {local_path}")
    return local_path

def process_data_with_spark(input_path: str):
    """Uses PySpark to clean and transform the data, saving as Parquet."""
    logger.info("Initializing PySpark Session...")
    
    # 1. Initialize Spark (local mode, using all available CPU cores)
    spark = SparkSession.builder \
        .appName("RideShare ETL") \
        .master("local[*]") \
        .getOrCreate()

    # 2. Extract: Read the JSON file (Tell Spark it is multiline!)
    raw_df = spark.read.option("multiline", "true").json(input_path)
    
    # 2.5 Flatten: The data is stuck inside a 'trips' array. 
    # We use explode() to turn the array into individual rows, 
    # then "trip.*" extracts all the nested columns out of the struct.
    flat_df = raw_df.select(explode(col("trips")).alias("trip")).select("trip.*")
    
    logger.info(f"Loaded {flat_df.count()} flat rows into Spark.")

    # 3. Transform: Clean and enrich the data (using flat_df now)
    cleaned_df = flat_df.filter((col("trip_distance_km") > 0) & (col("fare_amount") > 0)) \
        .withColumn("fare_per_km", round(col("fare_amount") / col("trip_distance_km"), 2)) \
        .withColumn("passenger_id", when(col("passenger_id").isNotNull(), "***MASKED***"))

    logger.info("Transformations applied.")
    cleaned_df.show(5) # Prints the first 5 rows to the terminal so you can see it

    # 4. Load: Write the data locally as Parquet, partitioned by trip status
    output_path = f"tmp/processed/{partition_path}"
    
    # We partition by 'status' (Completed/Canceled). Spark will create separate folders!
    cleaned_df.write \
        .mode("overwrite") \
        .partitionBy("status") \
        .parquet(output_path)
    
    logger.info(f"Saved processed Parquet files to {output_path}")
    spark.stop()
    return output_path

def upload_processed_data(local_dir: str):
    """Uploads the resulting Parquet files back to the Processed GCS bucket."""
    logger.info("Uploading processed Parquet files back to GCS...")
    client = storage.Client()
    bucket = client.bucket(PROCESSED_BUCKET)

    # Recursively find all files in our processed output folder
    for root, dirs, files in os.walk(local_dir):
        for file in files:
            # Skip Spark's success flags or hidden files
            if file.startswith("_") or file.startswith("."):
                continue
                
            local_file_path = os.path.join(root, file)
            # Create a clean GCS path
            gcs_path = local_file_path.replace("\\", "/").replace("tmp/processed/", "processed_trips/")
            
            blob = bucket.blob(gcs_path)
            blob.upload_from_filename(local_file_path)
            logger.info(f"Uploaded Parquet to gs://{PROCESSED_BUCKET}/{gcs_path}")

def main():
    try:
        # Step 1: Get data from Data Lake
        local_raw_path = download_raw_data()
        
        # Step 2: Distributed Processing
        local_processed_dir = process_data_with_spark(local_raw_path)
        
        # Step 3: Load to Processed Zone
        upload_processed_data(f"tmp/processed/{partition_path}")
        
        logger.info("PySpark Job Completed Successfully!")
    except Exception as e:
        logger.error(f"Pipeline failed: {e}")

if __name__ == "__main__":
    main()