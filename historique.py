import os
import json
import psycopg2

from dotenv import load_dotenv
from datetime import datetime, timedelta, timezone
from pathlib import Path
from api_client import requete_api

load_dotenv()

API = "https://api.openaq.org/v3"

if not os.getenv("OPENAQ_API_KEY"):
    raise ValueError("OPENAQ_API_KEY manquante")

headers = {"X-API-Key": os.environ["OPENAQ_API_KEY"]}

capteurs = [
    int(i) for i in os.environ["SENSOR_IDS"].split(",")
    if i.strip()
]

Path("data/raw").mkdir(parents=True, exist_ok=True)

# Connexion PostgreSQL avant la boucle
connexion = psycopg2.connect(
    host=os.environ["POSTGRES_HOST"],
    port=os.getenv("POSTGRES_PORT", "5432"),
    database=os.environ["POSTGRES_DB"],
    user=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"]
)

curseur = connexion.cursor()
curseur.execute(
    Path("init.sql").read_text(encoding="utf-8")
)

connexion.commit()

for sensor_id in capteurs:

    print("\nExtraction du capteur :", sensor_id)

    url = f"{API}/sensors/{sensor_id}"

    capteur = requete_api(url, headers, timeout=30)["results"][0]

    derniere = datetime.fromisoformat(
        capteur["datetimeLast"]["utc"].replace("Z", "+00:00")
    )

    # Recuperation du dernier horodatage charge
    curseur.execute("""
        SELECT dernier_horodatage
        FROM suivi_batch
        WHERE sensor_id = %s
    """, (sensor_id,))

    resultat = curseur.fetchone()

    if resultat:
        debut = resultat[0] - timedelta(days=1)
        print("Mode incremental")
    else:
        debut = derniere - timedelta(days=31)
        print("Mode chargement initial")

    fin = datetime.now(timezone.utc)

    print("Debut :", debut)
    print("Fin :", fin)

    params = {
        "datetime_from": debut.isoformat(),
        "datetime_to": fin.isoformat(),
        "limit": 1000,
        "page": 1
    }

    mesures = []

    while True:

        resultats = requete_api(
            f"{API}/sensors/{sensor_id}/measurements",
            headers, params
        )["results"]

        mesures.extend(resultats)

        print("Page :", params["page"],
              "- Mesures :", len(resultats))

        if len(resultats) < 1000:
            break

        params["page"] += 1

    if not mesures:
        print("Aucune mesure disponible")
        continue

    date_collecte = fin.strftime("%Y%m%d_%H%M%S_%f")

    chemin = f"data/raw/capteur_{sensor_id}_{date_collecte}.jsonl"

    # Ecriture atomique : un fichier incomplet ne sera jamais charge.
    temporaire = Path(chemin + ".tmp")
    with temporaire.open("w", encoding="utf-8") as fichier:

        for mesure in mesures:
            fichier.write(
                json.dumps(mesure, ensure_ascii=False) + "\n"
            )

    temporaire.replace(chemin)

    print("Nombre total de mesures :", len(mesures))
    print("Fichier enregistre :", chemin)

curseur.close()
connexion.close()

print("\nExtraction terminee")