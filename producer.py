
import argparse
import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from kafka import KafkaProducer


API = "https://api.openaq.org/v3"


# identification des capteurs

def extraire_sensor_id(nom_fichier):
    resultat = re.match(r"^capteur_(\d+)_", nom_fichier)

    if resultat is None:
        raise ValueError("Identifiant du capteur introuvable")

    return int(resultat.group(1))



# connection kafka

def creer_producteur():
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
    producteur.send(
        topic_rejets,
        key=str(rejet.get("sensor_id", "inconnu")),
        value=rejet
    ).get(timeout=10)


# validation et formatage

def construire_message(mesure, sensor_id, source):
    if not isinstance(mesure, dict):
        raise ValueError("La mesure doit être un objet JSON")

    valeur = mesure.get("value")
    parametre = mesure.get("parameter")
    periode = mesure.get("period")

    if not isinstance(parametre, dict):
        raise ValueError("Paramètre invalide")

    if not isinstance(periode, dict):
        raise ValueError("Période invalide")

    datetime_to = periode.get("datetimeTo")

    if not isinstance(datetime_to, dict):
        raise ValueError("Date de mesure invalide")

    date_fin = datetime_to.get("utc")

    if date_fin is None or valeur is None:
        raise ValueError("Valeur ou date manquante")

    if isinstance(valeur, bool) or not isinstance(valeur, (int, float)):
        raise ValueError("Valeur non numérique")

    if not isinstance(parametre.get("name"), str):
        raise ValueError("Polluant manquant")

    if not isinstance(parametre.get("units"), str):
        raise ValueError("Unité manquante")

    return {
        "sensor_id": sensor_id,
        "source": source,
        "timestamp_utc": date_fin,
        "timestamp_local": datetime_to.get("local"),
        "parameter": parametre["name"],
        "units": parametre["units"],
        "value": valeur,
        "raw": mesure
    }


# mode simulation

def traiter_fichier(
    producteur,
    fichier,
    topic_mesures,
    topic_rejets,
    delai,
    limite
):
    sensor_id = extraire_sensor_id(fichier.name)

    envoyees = 0
    rejetees = 0
    traitees = 0

    print(f"\nLecture du fichier : {fichier.name}")

    with fichier.open("r", encoding="utf-8") as source:

        for numero_ligne, ligne in enumerate(source, start=1):

            if limite > 0 and traitees >= limite:
                break

            ligne = ligne.strip()

            if not ligne:
                continue

            traitees += 1

            try:
                mesure = json.loads(ligne)

                message = construire_message(
                    mesure,
                    sensor_id,
                    "simulation"
                )

                producteur.send(
                    topic_mesures,
                    key=sensor_id,
                    value=message
                ).get(timeout=10)

                envoyees += 1

            except (
                json.JSONDecodeError,
                KeyError,
                TypeError,
                ValueError
            ) as erreur:

                rejet = {
                    "sensor_id": sensor_id,
                    "source": "simulation",
                    "fichier": fichier.name,
                    "ligne": numero_ligne,
                    "raison": str(erreur),
                    "contenu_brut": ligne
                }

                envoyer_rejet(
                    producteur,
                    topic_rejets,
                    rejet
                )

                rejetees += 1

            if delai > 0:
                time.sleep(delai)

    print(
        f"Terminé : {envoyees} envoyées, "
        f"{rejetees} rejets."
    )

    return envoyees, rejetees


def mode_simulation(args, producteur, topic_mesures, topic_rejets):

    dossier = Path(args.sim_dir)

    if not dossier.exists():
        raise FileNotFoundError(
            f"Dossier introuvable : {dossier}"
        )

    fichiers = sorted(dossier.glob("capteur_*.jsonl"))

    sensor_ids = {
        int(element.strip())
        for element in os.getenv("SENSOR_IDS", "").split(",")
        if element.strip().isdigit()
    }

    if sensor_ids:
        fichiers = [
            fichier for fichier in fichiers
            if extraire_sensor_id(fichier.name) in sensor_ids
        ]

    if not fichiers:
        raise FileNotFoundError("Aucun fichier JSONL trouvé")

    total_envoyees = 0
    total_rejetees = 0

    for fichier in fichiers:

        envoyees, rejetees = traiter_fichier(
            producteur,
            fichier,
            topic_mesures,
            topic_rejets,
            args.delay,
            args.limit
        )

        total_envoyees += envoyees
        total_rejetees += rejetees

    producteur.flush()

    print("\n===== BILAN SIMULATION =====")
    print("Mesures envoyées :", total_envoyees)
    print("Rejets :", total_rejetees)


#  requetes api avec nouvelles tentatives

def requete_api(url, headers, params):

    for tentative in range(5):

        try:
            response = requests.get(
                url,
                headers=headers,
                params=params,
                timeout=60
            )

            if response.status_code == 429 or response.status_code >= 500:

                if tentative == 4:
                    response.raise_for_status()

                attente = response.headers.get("Retry-After")

                try:
                    attente = float(attente)
                except (TypeError, ValueError):
                    attente = min(2 ** tentative, 60)

                attente = min(attente, 120)

                print(
                    f"API HTTP {response.status_code}. "
                    f"Nouvelle tentative dans {attente} secondes."
                )

                time.sleep(attente)
                continue

            response.raise_for_status()
            return response.json()

        except requests.exceptions.RequestException:

            if tentative == 4:
                raise

            attente = min(2 ** tentative, 60)

            print(
                f"Erreur de connexion API. "
                f"Nouvelle tentative dans {attente} secondes."
            )

            time.sleep(attente)



# recuperation des mesures openaq

def recuperer_mesures(sensor_id, headers, debut, fin):

    params = {
        "datetime_from": debut.isoformat(),
        "datetime_to": fin.isoformat(),
        "limit": 1000,
        "page": 1
    }

    mesures = []

    while True:

        resultat = requete_api(
            f"{API}/sensors/{sensor_id}/measurements",
            headers,
            params
        )

        nouvelles = resultat.get("results", [])

        mesures.extend(nouvelles)

        print(
            f"Capteur {sensor_id} | "
            f"Page {params['page']} | "
            f"{len(nouvelles)} mesures"
        )

        if len(nouvelles) < 1000:
            break

        params["page"] += 1

    return mesures



# mode api en mode reel

def mode_api(args, producteur, topic_mesures, topic_rejets):

    cle = os.getenv("OPENAQ_API_KEY")

    if not cle:
        raise ValueError("OPENAQ_API_KEY absente du fichier .env")

    sensor_ids = [
        int(element.strip())
        for element in os.getenv("SENSOR_IDS", "").split(",")
        if element.strip().isdigit()
    ]

    if not sensor_ids:
        raise ValueError("Aucun capteur configuré dans SENSOR_IDS")

    headers = {"X-API-Key": cle}

    # eviter de republier les memes mesures pendant l'execution
    deja_envoyees = set()

    premier_cycle = True

    print("\n===== MODE API OPENAQ =====")
    print("Capteurs :", sensor_ids)
    print("Intervalle :", args.interval, "secondes")

    while True:

        fin = datetime.now(timezone.utc)

        if premier_cycle:
            debut = fin - timedelta(hours=args.lookback_hours)
        else:
            # Chevauchement d'une heure pour récupérer
            # les éventuelles mesures publiées en retard
            debut = fin - timedelta(hours=1)

        print("\nNouveau cycle API")
        print("Début :", debut)
        print("Fin :", fin)

        for sensor_id in sensor_ids:

            try:
                mesures = recuperer_mesures(
                    sensor_id,
                    headers,
                    debut,
                    fin
                )

                for mesure in mesures:

                    try:
                        message = construire_message(
                            mesure,
                            sensor_id,
                            "api"
                        )

                        identifiant = (
                            sensor_id,
                            message["timestamp_utc"]
                        )

                        if identifiant in deja_envoyees:
                            continue

                        producteur.send(
                            topic_mesures,
                            key=sensor_id,
                            value=message
                        ).get(timeout=10)

                        deja_envoyees.add(identifiant)

                        print(
                            f"Mesure envoyée | "
                            f"Capteur {sensor_id} | "
                            f"{message['timestamp_utc']}"
                        )

                    except (KeyError, TypeError, ValueError) as erreur:

                        envoyer_rejet(
                            producteur,
                            topic_rejets,
                            {
                                "sensor_id": sensor_id,
                                "source": "api",
                                "raison": str(erreur),
                                "contenu": mesure
                            }
                        )

                producteur.flush()

            except requests.exceptions.RequestException as erreur:

                print(
                    f"Erreur API pour le capteur {sensor_id} : {erreur}"
                )

        premier_cycle = False

        print("\nCycle API terminé.")

        if args.once:
            break

        print(
            f"Prochaine interrogation dans "
            f"{args.interval} secondes."
        )

        time.sleep(args.interval)



# programme principale

def main():

    load_dotenv()

    analyseur = argparse.ArgumentParser(
        description="Producer Kafka OpenAQ"
    )

    analyseur.add_argument(
        "--mode",
        choices=["simulation", "api"],
        default="simulation"
    )

    analyseur.add_argument(
        "--sim-dir",
        default="./data/simulation"
    )

    analyseur.add_argument(
        "--delay",
        type=float,
        default=0.05
    )

    analyseur.add_argument(
        "--limit",
        type=int,
        default=0
    )

    analyseur.add_argument(
        "--interval",
        type=int,
        default=300,
        help="Intervalle API en secondes"
    )

    analyseur.add_argument(
        "--lookback-hours",
        type=int,
        default=24,
        help="Historique récupéré au premier cycle"
    )

    analyseur.add_argument(
        "--once",
        action="store_true",
        help="Effectuer un seul cycle API"
    )

    args = analyseur.parse_args()

    if args.interval <= 0 or args.lookback_hours <= 0:
        raise ValueError("Les intervalles doivent être positifs")

    if args.limit < 0:
        raise ValueError("--limit doit être positif ou nul")

    topic_mesures = os.getenv(
        "KAFKA_TOPIC_RAW",
        "openaq.mesures"
    )

    topic_rejets = os.getenv(
        "KAFKA_TOPIC_REJECTS",
        "openaq.rejets"
    )

    producteur = creer_producteur()

    try:

        if args.mode == "simulation":

            mode_simulation(
                args,
                producteur,
                topic_mesures,
                topic_rejets
            )

        else:

            mode_api(
                args,
                producteur,
                topic_mesures,
                topic_rejets
            )

    except KeyboardInterrupt:
        print("\nArrêt demandé.")

    finally:
        producteur.flush()
        producteur.close()
        print("Producteur Kafka arrêté.")


if __name__ == "__main__":
    main()
