import requests
import json
import time
from kafka import KafkaProducer
from datetime import datetime

# ----------------------------
# Kafka Setup
# ----------------------------
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

TOPIC = "global-weather"

# ----------------------------
# Global Top IT Cities
# ----------------------------
cities = {
    # USA
    "San Francisco": (37.7749, -122.4194),
    "Seattle": (47.6062, -122.3321),
    "New York": (40.7128, -74.0060),
    "Austin": (30.2672, -97.7431),
    "Boston": (42.3601, -71.0589),

    # India
    "Bangalore": (12.9716, 77.5946),
    "Hyderabad": (17.3850, 78.4867),
    "Pune": (18.5204, 73.8567),
    "Chennai": (13.0827, 80.2707),
    "Delhi": (28.6139, 77.2090),

    # UK
    "London": (51.5074, -0.1278),

    # Germany
    "Berlin": (52.5200, 13.4050),
    "Munich": (48.1351, 11.5820),

    # Canada
    "Toronto": (43.6532, -79.3832),
    "Vancouver": (49.2827, -123.1207),

    # Japan
    "Tokyo": (35.6762, 139.6503),

    # Singapore
    "Singapore": (1.3521, 103.8198),

    # Australia
    "Sydney": (-33.8688, 151.2093),
    "Melbourne": (-37.8136, 144.9631),

    # Israel
    "Tel Aviv": (32.0853, 34.7818),

    # South Korea
    "Seoul": (37.5665, 126.9780),

    # China
    "Shenzhen": (22.5431, 114.0579),
    "Beijing": (39.9042, 116.4074),

    # France
    "Paris": (48.8566, 2.3522),
}

# ----------------------------
# Weather Fetch Function
# ----------------------------
def fetch_weather(city, lat, lon):
    url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}&current_weather=true"
    )

    try:
        response = requests.get(url, timeout=5)
        response.raise_for_status()
        data = response.json()

        return {
            "city": city,
            "temperature": data["current_weather"]["temperature"],
            "wind_speed": data["current_weather"]["windspeed"],
            "timestamp": datetime.utcnow().isoformat()
        }

    except Exception as e:
        print(f"Error fetching weather for {city}: {e}")
        return None


# ----------------------------
# Streaming Loop
# ----------------------------
while True:
    for city, coords in cities.items():
        weather = fetch_weather(city, coords[0], coords[1])

        if weather:
            producer.send(TOPIC, weather)
            print("Sent:", weather)

    producer.flush()
    time.sleep(20)
