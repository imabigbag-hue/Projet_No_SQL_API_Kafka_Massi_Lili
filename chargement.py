import os
import json
import math
import hashlib
import psycopg2

from pathlib import Path
from dotenv import load_dotenv
from datetime import datetime, timezone
from psycopg2.extras import Json

load_dotenv()

connexion = psycopg2.connect(
    host=os.environ["POSTGRES_HOST"],
    database=os.environ["POSTGRES_DB"],
    user=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"]
)

stations = {
    7941: "Roubaix",
    7944: "Roubaix",
    13931342: "Wattignies",
    13931336: "Wattignies"
}

curseur = connexion.cursor()

# Creation des tables
curseur.execute(
    Path("init.sql").read_text(encoding="utf-8")
)

connexion.commit()

ajouts = 0
doublons = 0
rejets = 0

def nettoyer(mesure):

    valeur = float(mesure["value"])

    if not math.isfinite(valeur) or valeur < 0:
        raise ValueError("Valeur invalide")

    polluant = mesure["parameter"]["name"]

    if polluant not in ("pm10", "pm25"):
        raise ValueError("Polluant non reconnu")

    unite = mesure["parameter"]["units"]
    unite = unite.replace("μ", "µ").replace("³", "3")

    if unite == "mg/m3":
        valeur *= 1000

    elif unite not in ("µg/m3", "ug/m3"):
        raise ValueError("Unite invalide")

    date = mesure["period"]["datetimeTo"]["utc"]

    horodatage = datetime.fromisoformat(
        date.replace("Z", "+00:00")
    )

    if horodatage.tzinfo is None:
        raise ValueError("Fuseau horaire manquant")

    horodatage = horodatage.astimezone(timezone.utc)

    if horodatage > datetime.now(timezone.utc):
        raise ValueError("Date dans le futur")

    return horodatage, polluant, valeur, "µg/m³"


# Lecture des fichiers JSONL
dossier = os.getenv("RAW_DIR", "data/raw")

for fichier in Path(dossier).glob("capteur_*.jsonl"):

    sensor_id = int(fichier.stem.split("_")[1])

    if sensor_id not in stations:
        continue

    print("Traitement :", fichier.name)

    with fichier.open(encoding="utf-8") as f:

        for ligne in f:

            mesure = {"ligne": ligne}

            try:
                mesure = json.loads(ligne)
                donnees = nettoyer(mesure)

            except (ValueError, KeyError, TypeError) as erreur:

                empreinte = hashlib.sha256(
                    f"{sensor_id}:{ligne.strip()}".encode()
                ).hexdigest()

                curseur.execute("""
                    INSERT INTO rejets
                    (sensor_id, contenu, raison, empreinte)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (empreinte) DO NOTHING
                """, (
                    sensor_id,
                    Json({"ligne": ligne.strip()}),
                    str(erreur),
                    empreinte
                ))

                rejets += curseur.rowcount
                continue

            curseur.execute("""
                INSERT INTO mesures
                (sensor_id, station, horodatage,
                 polluant, valeur, unite)
                VALUES (%s, %s, %s, %s, %s, %s)

                ON CONFLICT (sensor_id, horodatage)
                DO NOTHING
            """, (
                sensor_id,
                stations[sensor_id],
                *donnees
            ))

            if curseur.rowcount == 1:
                     ajouts += 1
            else:
                    doublons += 1
                
            curseur.execute("""
                INSERT INTO suivi_batch
                (sensor_id, dernier_horodatage)
                VALUES (%s, %s)

                 ON CONFLICT (sensor_id)
                DO UPDATE SET dernier_horodatage = GREATEST(
                suivi_batch.dernier_horodatage,
                EXCLUDED.dernier_horodatage
                 )
                """, (sensor_id, donnees[0]))
           
connexion.commit()

curseur.close()
connexion.close()

print("\nChargement termine")
print("Mesures ajoutees :", ajouts)
print("Doublons ignores :", doublons)
print("Nouveaux rejets :", rejets)