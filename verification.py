import os
import requests
from dotenv import load_dotenv

load_dotenv()

headers = {
    "X-API-Key": os.environ["OPENAQ_API_KEY"]
}

capteurs = {
    7941: "Roubaix PM10",
    7944: "Roubaix PM2.5",
    24070: "Harnes PM10",
    7480201: "Harnes PM2.5",
    13931342: "Wattignies PM10",
    13931336: "Wattignies PM2.5"
}

for sensor_id, nom in capteurs.items():

    url = f"https://api.openaq.org/v3/sensors/{sensor_id}"

    response = requests.get(
        url, headers=headers, timeout=30
    )

    response.raise_for_status()

    capteur = response.json()["results"][0]

    print("\nCapteur :", sensor_id, nom)
    print("Premiere mesure :", capteur.get("datetimeFirst"))
    print("Derniere mesure :", capteur.get("datetimeLast"))