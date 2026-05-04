import os
import json
import logging
import requests
from datetime import datetime
from google.cloud import storage

# 1. Setup Production Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("IngestionPipeline")

# Configuration (In production, these would be environment variables)
API_URL = "http://host.docker.internal:8000/api/v1/daily-trips"
BUCKET_NAME = "rideshare-raw-lake-9988" # <--- CHANGE THIS TO YOUR BUCKET NAME

def fetch_data_from_api(url: str) -> dict:
    """Extracts data from the upstream REST API."""
    logger.info(f"Fetching data from API: {url}")
    try:
        response = requests.get(url)
        response.raise_for_status() # Raises an error for bad HTTP status codes (4xx, 5xx)
        data = response.json()
        logger.info(f"Successfully fetched {data.get('total_trips')} trips.")
        return data
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed to fetch data from API: {e}")
        raise

def upload_to_gcs(bucket_name: str, data: dict):
    """Loads JSON data into Google Cloud Storage using Hive-style partitioning."""
    logger.info("Connecting to Google Cloud Storage...")
    
    try:
        # Initialize the GCS client. It automatically uses GOOGLE_APPLICATION_CREDENTIALS
        client = storage.Client()
        bucket = client.bucket(bucket_name)

        # Create the partition path based on today's date
        now = datetime.now()
        partition_path = f"raw_trips/year={now.year}/month={now.strftime('%m')}/day={now.strftime('%d')}/trips.json"

        # Create a blob (the file object in GCS)
        blob = bucket.blob(partition_path)

        # Upload the data as a JSON string
        blob.upload_from_string(
            data=json.dumps(data, indent=2),
            content_type="application/json"
        )
        
        logger.info(f"Successfully uploaded data to gs://{bucket_name}/{partition_path}")
    
    except Exception as e:
        logger.error(f"Failed to upload to GCS: {e}")
        raise

def main():
    logger.info("Starting Daily Ingestion Job...")
    
    # Check if credentials are set (Fail-fast mechanism)
    if not os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
        logger.error("GOOGLE_APPLICATION_CREDENTIALS environment variable is not set!")
        return

    # Step 1: Extract
    raw_data = fetch_data_from_api(API_URL)
    
    # Step 2: Load
    upload_to_gcs(BUCKET_NAME, raw_data)
    
    logger.info("Ingestion Job Completed Successfully.")

if __name__ == "__main__":
    main()