
import argparse
import json
import os
import re
import time
from pathlib import Path

from dotenv import load_dotenv
from kafka import KafkaProducer


def extraire_sensor_id(nom_fichier):
    """
    Récupère l'identifiant du capteur depuis son nom.
    Exemple : capteur_7941_20261204.jsonl -> 7941
    """
    resultat = re.match(r"^capteur_(\d+)_", nom_fichier)

    if resultat is None:
        raise ValueError("Identifiant du capteur introuvable")

    return int(resultat.group(1))


def creer_producteur():
    """Crée la connexion au serveur Kafka."""

    serveurs = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092"
    )

    return KafkaProducer(
        bootstrap_servers=serveurs.split(","),
        key_serializer=lambda cle: str(cle).encode("utf-8"),
        value_serializer=lambda valeur: json.dumps(
            valeur,
            ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=3
    )


def envoyer_rejet(producteur, topic_rejets, rejet):
    """Envoie un message invalide vers le topic des rejets."""

    producteur.send(
        topic_rejets,
        key=str(rejet.get("sensor_id", "inconnu")),
        value=rejet
    ).get(timeout=10)


def traiter_fichier(
    producteur,
    fichier,
    topic_mesures,
    topic_rejets,
    delai
):
    """Lit un fichier JSONL et envoie ses mesures dans Kafka."""

    sensor_id = extraire_sensor_id(fichier.name)

    envoyees = 0
    rejetees = 0

    print(f"\nLecture du fichier : {fichier.name}")
    print(f"Capteur : {sensor_id}")

    with fichier.open("r", encoding="utf-8") as source:

        for numero_ligne, ligne in enumerate(source, start=1):

            ligne = ligne.strip()

            if not ligne:
                continue

            # Étape 1 : décoder le JSON
            try:
                mesure = json.loads(ligne)

            except json.JSONDecodeError as erreur:
                rejet = {
                    "sensor_id": sensor_id,
                    "source": "simulation",
                    "fichier": fichier.name,
                    "ligne": numero_ligne,
                    "raison": f"JSON invalide : {erreur}",
                    "contenu_brut": ligne
                }

                envoyer_rejet(producteur, topic_rejets, rejet)
                rejetees += 1
                continue

            # Étape 2 : vérifier la structure minimale
            try:
                if not isinstance(mesure, dict):
                    raise ValueError("La mesure doit être un objet JSON")

                valeur = mesure["value"]
                parametre = mesure["parameter"]
                periode = mesure["period"]

                if not isinstance(parametre, dict):
                    raise ValueError("Paramètre invalide")

                if not isinstance(periode, dict):
                    raise ValueError("Période invalide")

                date_fin = periode["datetimeTo"]["utc"]

                if valeur is None or date_fin is None:
                    raise ValueError("Valeur ou date manquante")

                if not isinstance(valeur, (int, float)) or isinstance(valeur, bool):
                    raise ValueError("La valeur doit être numérique")

                if not isinstance(parametre.get("name"), str):
                    raise ValueError("Polluant manquant")

                if not isinstance(parametre.get("units"), str):
                    raise ValueError("Unité manquante")

            except (KeyError, TypeError, ValueError) as erreur:
                rejet = {
                    "sensor_id": sensor_id,
                    "source": "simulation",
                    "fichier": fichier.name,
                    "ligne": numero_ligne,
                    "raison": str(erreur),
                    "contenu_brut": mesure
                }

                envoyer_rejet(producteur, topic_rejets, rejet)
                rejetees += 1
                continue

            # Étape 3 : construire le message Kafka
            message = {
                "sensor_id": sensor_id,
                "source": "simulation",
                "timestamp_utc": date_fin,
                "timestamp_local": periode["datetimeTo"].get("local"),
                "parameter": parametre["name"],
                "units": parametre["units"],
                "value": valeur,
                "raw": mesure
            }

            # Étape 4 : envoyer la mesure dans Kafka
            producteur.send(
                topic_mesures,
                key=sensor_id,
                value=message
            ).get(timeout=10)

            envoyees += 1

            if envoyees % 100 == 0:
                print(f"{envoyees} mesures envoyées...")

            if delai > 0:
                time.sleep(delai)

    print(
        f"Terminé : {envoyees} mesures envoyées, "
        f"{rejetees} rejets."
    )

    return envoyees, rejetees


def main():
    load_dotenv()

    analyseur = argparse.ArgumentParser(
        description="Producteur Kafka OpenAQ en mode simulation"
    )

    analyseur.add_argument(
        "--sim-dir",
        default="./data/simulation",
        help="Dossier contenant les fichiers JSONL"
    )

    analyseur.add_argument(
        "--delay",
        type=float,
        default=0.05,
        help="Délai entre deux mesures, en secondes"
    )

    analyseur.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Nombre maximal de mesures par fichier (0 = illimité)"
    )

    args = analyseur.parse_args()

    dossier = Path(args.sim_dir)

    if not dossier.exists():
        raise FileNotFoundError(
            f"Dossier de simulation introuvable : {dossier}"
        )

    fichiers = sorted(dossier.glob("capteur_*.jsonl"))

    if not fichiers:
        raise FileNotFoundError(
            f"Aucun fichier JSONL trouvé dans {dossier}"
        )

    sensor_ids = {
        int(element.strip())
        for element in os.getenv(
            "SENSOR_IDS",
            ""
        ).split(",")
        if element.strip().isdigit()
    }

    if sensor_ids:
        fichiers = [
            fichier for fichier in fichiers
            if extraire_sensor_id(fichier.name) in sensor_ids
        ]

    topic_mesures = os.getenv(
        "KAFKA_TOPIC_RAW",
        "openaq.mesures"
    )

    topic_rejets = os.getenv(
        "KAFKA_TOPIC_REJECTS",
        "openaq.rejets"
    )

    producteur = creer_producteur()

    total_envoyees = 0
    total_rejetees = 0

    try:
        for fichier in fichiers:
            envoyees, rejetees = traiter_fichier(
                producteur,
                fichier,
                topic_mesures,
                topic_rejets,
                args.delay
            )

            total_envoyees += envoyees
            total_rejetees += rejetees

            # Limite facultative par fichier
            if args.limit > 0:
                print(
                    "Attention : --limit sera pris en charge "
                    "dans la prochaine version du producteur."
                )

        producteur.flush()

        print("\n===== BILAN DU PRODUCTEUR =====")
        print(f"Mesures envoyées : {total_envoyees}")
        print(f"Messages rejetés : {total_rejetees}")

    finally:
        producteur.close()


if __name__ == "__main__":
    main()
