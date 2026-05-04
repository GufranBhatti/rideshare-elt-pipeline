import logging
import random
from datetime import datetime, timedelta
from typing import List
from fastapi import FastAPI
from pydantic import BaseModel, Field
from faker import Faker

# 1. Setup Production Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("RideShareAPI")

app = FastAPI(title="RideShare Mock Data API", version="1.0.0")
fake = Faker()

# 2. Define the Data Contract (Pydantic Models)
# These models ensure our API always returns data in the exact structure expected.
class Trip(BaseModel):
    trip_id: str = Field(..., description="Unique identifier for the trip")
    driver_id: str = Field(..., description="Unique identifier for the driver")
    passenger_id: str = Field(..., description="Unique identifier for the passenger")
    pickup_location: str = Field(..., description="City or coordinates of pickup")
    dropoff_location: str = Field(..., description="City or coordinates of dropoff")
    fare_amount: float = Field(..., description="Total cost of the ride")
    trip_distance_km: float = Field(..., description="Distance in kilometers")
    status: str = Field(..., description="Completed or Canceled")
    timestamp: str = Field(..., description="ISO 8601 formatted timestamp")

class DailyTripsResponse(BaseModel):
    date: str
    total_trips: int
    trips: List[Trip]

# 3. The Data Generation Logic
def generate_mock_trips(num_trips: int = 50) -> List[Trip]:
    """Generates a list of randomized trip data."""
    trips = []
    statuses = ["Completed", "Completed", "Completed", "Canceled"] # 75% completion rate

    for _ in range(num_trips):
        trip = Trip(
            trip_id=fake.uuid4(),
            driver_id=f"DRV-{fake.random_int(min=100, max=999)}",
            passenger_id=f"PAX-{fake.random_int(min=1000, max=9999)}",
            pickup_location=fake.city(),
            dropoff_location=fake.city(),
            fare_amount=round(random.uniform(5.0, 50.0), 2),
            trip_distance_km=round(random.uniform(2.0, 30.0), 1),
            status=random.choice(statuses),
            # Generate a timestamp from sometime in the last 24 hours
            timestamp=(datetime.now() - timedelta(minutes=random.randint(1, 1440))).isoformat()
        )
        trips.append(trip)
    
    return trips

# 4. The API Endpoint
@app.get("/api/v1/daily-trips", response_model=DailyTripsResponse)
def get_daily_trips(limit: int = 100):
    """
    Simulates an endpoint that the Data Engineering pipeline will call daily
    to fetch the previous day's ride data.
    """
    logger.info(f"Received request to generate {limit} trips.")
    
    try:
        trips_data = generate_mock_trips(num_trips=limit)
        response = DailyTripsResponse(
            date=datetime.now().strftime("%Y-%m-%d"),
            total_trips=len(trips_data),
            trips=trips_data
        )
        logger.info("Successfully generated and returned trip data.")
        return response
    except Exception as e:
        logger.error(f"Error generating trip data: {e}")
        raise