
import hashlib
import json
import os
import signal
from datetime import datetime, timezone
from typing import Any

import psycopg2
import redis
from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer
from psycopg2.extras import Json
from validation import STATIONS, nettoyer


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

def nettoyer_message(message, sensor_id=None):
    if not isinstance(message, dict):
        raise ValueError("Le message doit etre un objet JSON")
    raw = message.get("raw")
    if not isinstance(raw, dict):
        raw = message
    # Le format OpenAQ brut est prioritaire. Accepte aussi le format plat Kafka.
    if isinstance(raw.get("parameter"), dict):
        return nettoyer(raw, sensor_id)
    return nettoyer({
        "value": raw.get("value"),
        "parameter": {"name": message.get("parameter"), "units": message.get("units")},
        "period": {"datetimeTo": {"utc": message.get("timestamp_utc")}},
    }, sensor_id)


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

        # Redis doit refleter la version effectivement conservee en SQL,
        # meme si une mesure du meme identifiant est rejouee avec une autre valeur.
        curseur.execute("""
            SELECT station, horodatage, polluant, valeur, unite
            FROM mesures WHERE sensor_id = %s AND horodatage = %s
        """, (sensor_id, horodatage))
        mesure = curseur.fetchone()
    connexion.commit()
    return inseree, mesure


# --------------------------------------------------
# 8. MISE A JOUR IDEMPOTENTE DE REDIS
# --------------------------------------------------

REDIS_SCRIPT = """
local latest_key = KEYS[1]
local recent_key = KEYS[2]
local encoded = ARGV[1]
local timestamp = ARGV[2]

local current = redis.call("GET", latest_key)
if not current then
    redis.call("SET", latest_key, encoded)
else
    local ok, data = pcall(cjson.decode, current)
    if not ok or type(data) ~= "table" or not data.horodatage
       or type(data.horodatage) ~= "string"
       or timestamp >= data.horodatage then
        redis.call("SET", latest_key, encoded)
    end
end

-- Un capteur : un seul enregistrement par horodatage, meme si la source change.
-- On conserve les 50 dates les plus recentes, dans l'ordre chronologique inverse.
local entries = {{ts = timestamp, raw = encoded}}
local seen = {[timestamp] = true}
for _, raw in ipairs(redis.call("LRANGE", recent_key, 0, -1)) do
    local ok, data = pcall(cjson.decode, raw)
    if ok and type(data) == "table" and type(data.horodatage) == "string"
       and not seen[data.horodatage] then
        seen[data.horodatage] = true
        entries[#entries + 1] = {ts = data.horodatage, raw = raw}
    end
end
table.sort(entries, function(a, b) return a.ts > b.ts end)
redis.call("DEL", recent_key)
for i = 1, math.min(50, #entries) do
    redis.call("RPUSH", recent_key, entries[i].raw)
end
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
):
    snapshot = {
        "sensor_id": sensor_id,
        "station": station,
        "horodatage": horodatage.astimezone(timezone.utc).isoformat(),
        "polluant": polluant,
        "valeur": valeur,
        "unite": unite,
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
        horodatage.astimezone(timezone.utc).isoformat(),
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
        if message_kafka.value is None:
            raise ValueError("Message Kafka vide")
        message = json.loads(message_kafka.value.decode("utf-8"))

        sensor_id = extraire_sensor_id(
            message,
            message_kafka.key,
        )

        if sensor_id not in STATIONS:
            if not -(2**31) <= sensor_id < 2**31:
                sensor_id = 0
            raise ValueError("Capteur non reconnu")
        if message_kafka.key != str(sensor_id).encode("utf-8"):
            raise ValueError("Cle Kafka incompatible avec le capteur")

        horodatage, polluant, valeur, unite = nettoyer_message(
            message, sensor_id
        )

        station = STATIONS[sensor_id]

        inseree, mesure_sql = enregistrer_mesure(
            connexion,
            sensor_id,
            station,
            horodatage,
            polluant,
            valeur,
            unite,
        )

        mettre_a_jour_redis(client_redis, sensor_id, *mesure_sql)

        return "inseree" if inseree else "doublon"

    except (ValueError, TypeError, KeyError, UnicodeDecodeError,
            json.JSONDecodeError) as erreur:

        raison = str(erreur)

        # Conserver le contenu reçu même si le JSON est invalide.
        if message is None:
            contenu = {
                "message_brut": (message_kafka.value or b"").decode(
                    "utf-8",
                    errors="replace",
                )
            }
        else:
            contenu = message

        try:
            serialise = json.dumps(contenu, ensure_ascii=False, allow_nan=False)
            if "\\u0000" in serialise:
                raise ValueError("Octet nul")
            serialise.encode("utf-8")
        except (ValueError, UnicodeError):
            contenu = {"message_brut": repr(message_kafka.value)}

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
