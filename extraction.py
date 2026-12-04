import os
import requests
from dotenv import load_dotenv

load_dotenv()

url = "https://api.openaq.org/v3/locations"

headers = {
    "X-API-Key": os.environ["OPENAQ_API_KEY"]
}

params = {
    "iso": "FR",
    "coordinates": "50.6292,3.0573",
    "radius": 25000,
    "limit": 100
}

response = requests.get(
    url,
    headers=headers,
    params=params,
    timeout=30
)

response.raise_for_status()

for station in response.json()["results"]:
    print("Station :", station["name"])

    for sensor in station["sensors"]:
        print(
            sensor["id"],
            sensor["parameter"]["name"]
        )