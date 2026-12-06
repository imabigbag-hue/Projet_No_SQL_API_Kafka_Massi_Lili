
import hashlib
import json
import math
import os
import signal
from datetime import datetime, timezone
from typing import Any

import psycopg2
import redis
from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer
from psycopg2.extras import Json


STATIONS = {
    7941: "Roubaix",
    7944: "Roubaix",
    13931342: "Wattignies",
    13931336: "Wattignies",
}

running = True


# --------------------------------------------------
# 1. ARRET PROPRE
# --------------------------------------------------

def handle_stop(signum: int, frame: Any) -> None:
    global running
    running = False


# --------------------------------------------------
# 2. CONNEXION AUX SERVICES
# --------------------------------------------------

def creer_connexion_postgres():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        database=os.getenv("POSTGRES_DB", "openaq"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.environ["POSTGRES_PASSWORD"],
    )


def creer_client_redis():
    client = redis.Redis(
        host=os.getenv("REDIS_HOST", "localhost"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
    )
    client.ping()
    return client


# --------------------------------------------------
# 3. NORMALISATION DES UNITES
# --------------------------------------------------

def normaliser_unite(unite):
    if not isinstance(unite, str):
        return None

    unite = (
        unite.strip()
        .replace("μ", "µ")
        .replace("Â", "")
    )

    if unite in ("mg/m3", "mg/m³"):
        return "mg/m³"

    if unite in ("µg/m3", "ug/m3", "µg/m³", "ug/m³"):
        return "µg/m³"

    return None


# --------------------------------------------------
# 4. VALIDATION D'UNE MESURE
# --------------------------------------------------

def nettoyer_message(message):
    if not isinstance(message, dict):
        raise ValueError("Le message doit être un objet JSON")

    raw = message.get("raw")
    if not isinstance(raw, dict):
        raw = message

    valeur_brute = raw.get("value")

    if isinstance(valeur_brute, bool) or valeur_brute is None:
        raise ValueError("Valeur manquante ou invalide")

    try:
        valeur = float(valeur_brute)
    except (TypeError, ValueError):
        raise ValueError("Valeur non numérique")

    if not math.isfinite(valeur) or valeur < 0:
        raise ValueError("Valeur négative ou non finie")

    parametre = raw.get("parameter")
    if not isinstance(parametre, dict):
        parametre = {}

    polluant = parametre.get("name") or message.get("parameter")

    if polluant not in ("pm10", "pm25"):
        raise ValueError("Polluant non reconnu")

    unite_brute = parametre.get("units") or message.get("units")
    unite = normaliser_unite(unite_brute)

    if unite is None:
        raise ValueError("Unité non reconnue")

    if unite == "mg/m³":
        valeur *= 1000

    periode = raw.get("period")
    if not isinstance(periode, dict):
        periode = {}

    datetime_to = periode.get("datetimeTo")
    if not isinstance(datetime_to, dict):
        datetime_to = {}

    date_str = datetime_to.get("utc") or message.get("timestamp_utc")

    if not date_str:
        raise ValueError("Horodatage manquant")

    try:
        horodatage = datetime.fromisoformat(
            str(date_str).replace("Z", "+00:00")
        )
    except ValueError:
        raise ValueError("Format de date invalide")

    if horodatage.tzinfo is None:
        raise ValueError("Fuseau horaire manquant")

    horodatage = horodatage.astimezone(timezone.utc)

    if horodatage > datetime.now(timezone.utc):
        raise ValueError("Date dans le futur")

    return horodatage, polluant, valeur, "µg/m³"


# --------------------------------------------------
# 5. EXTRACTION DE L'IDENTIFIANT DU CAPTEUR
# --------------------------------------------------

def extraire_sensor_id(message, kafka_key=None):
    if isinstance(message, dict):
        valeur = message.get("sensor_id")

        if isinstance(valeur, int) and not isinstance(valeur, bool):
            return valeur

        if isinstance(valeur, str) and valeur.isdigit():
            return int(valeur)

    if kafka_key:
        try:
            return int(kafka_key.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            pass

    return 0


# --------------------------------------------------
# 6. ENREGISTREMENT D'UN REJET DANS POSTGRESQL
# --------------------------------------------------

def enregistrer_rejet(connexion, sensor_id, contenu, raison):
    contenu_brut = json.dumps(
        contenu,
        ensure_ascii=False,
        sort_keys=True,
        default=str,
    )

    empreinte = hashlib.sha256(
        f"{sensor_id}:{contenu_brut}".encode("utf-8")
    ).hexdigest()

    with connexion.cursor() as curseur:
        curseur.execute(
            """
            INSERT INTO rejets (
                sensor_id,
                contenu,
                raison,
                empreinte
            )
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (empreinte) DO NOTHING
            """,
            (
                sensor_id,
                Json(contenu),
                raison,
                empreinte,
            ),
        )

    connexion.commit()


# --------------------------------------------------
# 7. ENREGISTREMENT D'UNE MESURE DANS POSTGRESQL
# --------------------------------------------------

def enregistrer_mesure(
    connexion,
    sensor_id,
    station,
    horodatage,
    polluant,
    valeur,
    unite,
):
    with connexion.cursor() as curseur:
        curseur.execute(
            """
            INSERT INTO mesures (
                sensor_id,
                station,
                horodatage,
                polluant,
                valeur,
                unite
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (sensor_id, horodatage) DO NOTHING
            """,
            (
                sensor_id,
                station,
                horodatage,
                polluant,
                valeur,
                unite,
            ),
        )

        inseree = curseur.rowcount == 1

    connexion.commit()
    return inseree


# --------------------------------------------------
# 8. MISE A JOUR IDEMPOTENTE DE REDIS
# --------------------------------------------------

REDIS_SCRIPT = """
local latest_key = KEYS[1]
local recent_key = KEYS[2]

local encoded = ARGV[1]
local timestamp = ARGV[2]

-- Mettre a jour la derniere mesure seulement
-- si elle est plus recente que celle deja stockee.
local current = redis.call("GET", latest_key)

if not current then
    redis.call("SET", latest_key, encoded)
else
    local ok, data = pcall(cjson.decode, current)

    if not ok or not data.horodatage
       or timestamp >= data.horodatage then
        redis.call("SET", latest_key, encoded)
    end
end

-- Eviter les doublons lors d'une relecture Kafka.
redis.call("LREM", recent_key, 0, encoded)
redis.call("LPUSH", recent_key, encoded)
redis.call("LTRIM", recent_key, 0, 49)

return 1
"""


def mettre_a_jour_redis(
    client,
    sensor_id,
    station,
    horodatage,
    polluant,
    valeur,
    unite,
    source,
):
    snapshot = {
        "sensor_id": sensor_id,
        "station": station,
        "horodatage": horodatage.isoformat(),
        "polluant": polluant,
        "valeur": valeur,
        "unite": unite,
        "source": source,
    }

    encoded = json.dumps(
        snapshot,
        ensure_ascii=False,
        sort_keys=True,
    )

    latest_key = f"openaq:dernier:capteur:{sensor_id}"
    recent_key = f"openaq:recent:capteur:{sensor_id}"

    client.eval(
        REDIS_SCRIPT,
        2,
        latest_key,
        recent_key,
        encoded,
        horodatage.isoformat(),
    )


# --------------------------------------------------
# 9. TRAITEMENT D'UN MESSAGE KAFKA
# --------------------------------------------------

def traiter_message(
    message_kafka,
    connexion,
    client_redis,
    producteur_rejets,
    topic_rejets,
):
    sensor_id = 0
    message = None

    try:
        # Décodage JSON effectué ici pour pouvoir
        # traiter aussi les messages JSON mal formés.
        message = json.loads(
            message_kafka.value.decode("utf-8")
        )

        sensor_id = extraire_sensor_id(
            message,
            message_kafka.key,
        )

        if sensor_id not in STATIONS:
            raise ValueError("Capteur non reconnu")

        horodatage, polluant, valeur, unite = nettoyer_message(
            message
        )

        station = STATIONS[sensor_id]

        inseree = enregistrer_mesure(
            connexion,
            sensor_id,
            station,
            horodatage,
            polluant,
            valeur,
            unite,
        )

        source = (
            message.get("source", "kafka")
            if isinstance(message, dict)
            else "kafka"
        )

        mettre_a_jour_redis(
            client_redis,
            sensor_id,
            station,
            horodatage,
            polluant,
            valeur,
            unite,
            str(source),
        )

        return "inseree" if inseree else "doublon"

    except (ValueError, TypeError, KeyError, UnicodeDecodeError,
            json.JSONDecodeError) as erreur:

        raison = str(erreur)

        # Conserver le contenu reçu même si le JSON est invalide.
        if message is None:
            contenu = {
                "message_brut": message_kafka.value.decode(
                    "utf-8",
                    errors="replace",
                )
            }
        else:
            contenu = message

        enregistrer_rejet(
            connexion,
            sensor_id,
            contenu,
            raison,
        )

        # Le rejet doit être publié avec succès avant
        # de considérer le message comme traité.
        producteur_rejets.send(
            topic_rejets,
            key=sensor_id,
            value={
                "sensor_id": sensor_id,
                "raison": raison,
                "contenu": contenu,
            },
        ).get(timeout=10)

        return "rejet"


# --------------------------------------------------
# 10. PROGRAMME PRINCIPAL
# --------------------------------------------------

def main():
    load_dotenv()

    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGTERM, handle_stop)

    bootstrap_servers = [
        serveur.strip()
        for serveur in os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS",
            "localhost:9092",
        ).split(",")
        if serveur.strip()
    ]

    topic_raw = os.getenv(
        "KAFKA_TOPIC_RAW",
        "openaq.mesures",
    )

    topic_rejets = os.getenv(
        "KAFKA_TOPIC_REJECTS",
        "openaq.rejets",
    )

    group_id = os.getenv(
        "KAFKA_CONSUMER_GROUP",
        "openaq-consumer-group",
    )

    connexion = creer_connexion_postgres()
    client_redis = creer_client_redis()

    consumer = None
    producteur_rejets = None

    mesures_inserees = 0
    doublons = 0
    rejets = 0

    try:
        consumer = KafkaConsumer(
            topic_raw,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )

        producteur_rejets = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            key_serializer=lambda cle: str(cle).encode("utf-8"),
            value_serializer=lambda valeur: json.dumps(
                valeur,
                ensure_ascii=False,
            ).encode("utf-8"),
            acks="all",
            retries=3,
        )

        print("Consommateur Kafka démarré.")
        print(f"Topic écouté : {topic_raw}")
        print(f"Groupe : {group_id}")

        while running:
            records = consumer.poll(timeout_ms=1000)

            if not records:
                continue

            nouvelles = 0
            doublons_lot = 0
            rejets_lot = 0

            # Si une erreur technique survient, aucun offset
            # de ce lot ne sera validé.
            for _, messages in records.items():
                for message_kafka in messages:
                    resultat = traiter_message(
                        message_kafka,
                        connexion,
                        client_redis,
                        producteur_rejets,
                        topic_rejets,
                    )

                    if resultat == "inseree":
                        nouvelles += 1
                    elif resultat == "doublon":
                        doublons_lot += 1
                    elif resultat == "rejet":
                        rejets_lot += 1

            # Attendre la confirmation des publications Kafka.
            producteur_rejets.flush()

            # Valider les offsets seulement après le traitement.
            consumer.commit()

            mesures_inserees += nouvelles
            doublons += doublons_lot
            rejets += rejets_lot

            print(
                f"Lot validé | Nouvelles mesures : {nouvelles} "
                f"| Doublons : {doublons_lot} "
                f"| Rejets : {rejets_lot}"
            )

    finally:
        if consumer is not None:
            consumer.close()

        if producteur_rejets is not None:
            producteur_rejets.close()

        client_redis.close()
        connexion.close()

        print("\nArrêt du consommateur.")
        print(f"Mesures insérées : {mesures_inserees}")
        print(f"Doublons ignorés : {doublons}")
        print(f"Rejets : {rejets}")


if __name__ == "__main__":
    main()
