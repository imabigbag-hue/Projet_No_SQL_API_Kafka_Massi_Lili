import hashlib
import json
import math
import os
import signal
import subprocess
from datetime import datetime, timezone
from typing import Any

from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer
import redis


STATIONS: dict[int, str] = {
    7941: "Roubaix",
    7944: "Roubaix",
    13931342: "Wattignies",
    13931336: "Wattignies",
}

running = True


def handle_stop(signum: int, frame: Any) -> None:
    global running
    running = False


def get_redis_client() -> redis.Redis:
    return redis.Redis(
        host=os.getenv("REDIS_HOST", "localhost"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True,
    )


def normalize_unit(raw_unit: str | None) -> str | None:
    if not raw_unit:
        return None
    cleaned = raw_unit.strip()
    if cleaned in {"mg/m3", "mg/m³", "mg/mÂ³"}:
        return "mg/m³"
    cleaned_ug = (
        cleaned.replace("Î¼", "µ")
        .replace("Âµ", "µ")
        .replace("Â³", "³")
    )
    if cleaned_ug in {"µg/m³", "ug/m³", "ug/m3", "µg/m3"}:
        return "µg/m³"
    return None


def nettoyer_message(msg: dict[str, Any]) -> tuple[datetime, str, float, str]:
    raw = msg.get("raw") if isinstance(msg.get("raw"), dict) else msg

    valeur = float(raw["value"])
    if not math.isfinite(valeur) or valeur < 0:
        raise ValueError("Valeur invalide")

    polluant = raw.get("parameter", {}).get("name")
    if polluant not in ("pm10", "pm25"):
        raise ValueError("Polluant non reconnu")

    raw_unit = raw.get("parameter", {}).get("units") or msg.get("units")
    unite = normalize_unit(raw_unit)
    if unite is None:
        raise ValueError("Unite invalide")
    if unite == "mg/m³":
        valeur *= 1000.0

    period = raw.get("period") if isinstance(raw.get("period"), dict) else {}
    dt_to = period.get("datetimeTo") if isinstance(period.get("datetimeTo"), dict) else {}
    date_str = dt_to.get("utc") or msg.get("timestamp_utc")
    if not date_str:
        raise ValueError("Horodatage manquant")

    horodatage = datetime.fromisoformat(str(date_str).replace("Z", "+00:00"))
    if horodatage.tzinfo is None:
        raise ValueError("Fuseau horaire manquant")

    horodatage = horodatage.astimezone(timezone.utc)
    if horodatage > datetime.now(timezone.utc):
        raise ValueError("Date dans le futur")

    return horodatage, polluant, valeur, "µg/m³"


def sql_escape(val: str) -> str:
    return val.replace("'", "''")


def exec_psql_batch(statements: list[str]) -> None:
    if not statements:
        return
    container = os.getenv("POSTGRES_CONTAINER", "openaq_postgres")
    user = os.getenv("POSTGRES_USER", "postgres")
    db = os.getenv("POSTGRES_DB", "openaq")

    sql_script = "BEGIN;\n" + "\n".join(statements) + "\nCOMMIT;\n"
    proc = subprocess.run(
        ["docker", "exec", "-i", container, "psql", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", db],
        input=sql_script.encode("utf-8"),
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        stderr_txt = proc.stderr.decode("utf-8", errors="replace")
        raise RuntimeError(f"Erreur psql : {stderr_txt}")


def build_rejet_sql(sensor_id: int, raw_payload: str, raison: str) -> str:
    empreinte = hashlib.sha256(f"{sensor_id}:{raw_payload}".encode("utf-8")).hexdigest()
    contenu_json = json.dumps({"ligne": raw_payload}, ensure_ascii=False)
    return (
        f"INSERT INTO rejets (sensor_id, contenu, raison, empreinte) "
        f"VALUES ({sensor_id}, '{sql_escape(contenu_json)}'::jsonb, '{sql_escape(raison)}', '{empreinte}') "
        f"ON CONFLICT (empreinte) DO NOTHING;"
    )


def build_mesure_sql(
    sensor_id: int,
    station: str,
    horodatage: datetime,
    polluant: str,
    valeur: float,
    unite: str,
) -> tuple[str, str]:
    iso_ts = horodatage.isoformat()
    ins_mesure = (
        f"INSERT INTO mesures (sensor_id, station, horodatage, polluant, valeur, unite) "
        f"VALUES ({sensor_id}, '{sql_escape(station)}', '{iso_ts}'::timestamptz, "
        f"'{sql_escape(polluant)}', {valeur}, '{sql_escape(unite)}') "
        f"ON CONFLICT (sensor_id, horodatage) DO NOTHING;"
    )
    ups_batch = (
        f"INSERT INTO suivi_batch (sensor_id, dernier_horodatage) "
        f"VALUES ({sensor_id}, '{iso_ts}'::timestamptz) "
        f"ON CONFLICT (sensor_id) DO UPDATE SET dernier_horodatage = "
        f"GREATEST(suivi_batch.dernier_horodatage, EXCLUDED.dernier_horodatage);"
    )
    return ins_mesure, ups_batch


def mettre_a_jour_redis(
    r: redis.Redis,
    sensor_id: int,
    station: str,
    horodatage: datetime,
    polluant: str,
    valeur: float,
    unite: str,
    source: str,
) -> None:
    snapshot = {
        "sensor_id": sensor_id,
        "station": station,
        "horodatage": horodatage.isoformat(),
        "polluant": polluant,
        "valeur": valeur,
        "unite": unite,
        "source": source,
    }
    encoded = json.dumps(snapshot, ensure_ascii=False)
    latest_key = f"openaq:dernier:capteur:{sensor_id}"
    recent_key = f"openaq:recent:capteur:{sensor_id}"

    pipe = r.pipeline()
    pipe.set(latest_key, encoded)
    pipe.lpush(recent_key, encoded)
    pipe.ltrim(recent_key, 0, 49)
    pipe.execute()


def main() -> None:
    load_dotenv()
    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGTERM, handle_stop)

    bootstrap_servers = [
        s.strip()
        for s in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
        if s.strip()
    ]
    topic_raw = os.getenv("KAFKA_TOPIC_RAW", "openaq.mesures")
    topic_rejects = os.getenv("KAFKA_TOPIC_REJECTS", "openaq.rejets")
    group_id = os.getenv("KAFKA_CONSUMER_GROUP", "openaq-consumer-group")

    consumer = KafkaConsumer(
        topic_raw,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )

    reject_producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    r_client = get_redis_client()
    traites = 0
    rejets = 0

    try:
        while running:
            records = consumer.poll(timeout_ms=500)
            if not records:
                continue

            sql_statements: list[str] = []
            redis_updates: list[tuple[int, str, datetime, str, float, str, str]] = []

            for _, messages in records.items():
                for message in messages:
                    msg = message.value
                    raw_str = json.dumps(msg, ensure_ascii=False)
                    sensor_id = int(msg.get("sensor_id", 0)) if isinstance(msg, dict) else 0

                    if sensor_id not in STATIONS:
                        rejets += 1
                        sql_statements.append(build_rejet_sql(sensor_id, raw_str, "Capteur non reconnu"))
                        reject_producer.send(
                            topic_rejects,
                            key=sensor_id,
                            value={"sensor_id": sensor_id, "raison": "Capteur non reconnu", "contenu": msg},
                        )
                        continue

                    try:
                        horodatage, polluant, valeur, unite = nettoyer_message(msg)
                    except (ValueError, KeyError, TypeError) as exc:
                        rejets += 1
                        sql_statements.append(build_rejet_sql(sensor_id, raw_str, str(exc)))
                        reject_producer.send(
                            topic_rejects,
                            key=sensor_id,
                            value={"sensor_id": sensor_id, "raison": str(exc), "contenu": msg},
                        )
                        continue

                    station = STATIONS[sensor_id]
                    ins_m, ups_b = build_mesure_sql(sensor_id, station, horodatage, polluant, valeur, unite)
                    sql_statements.extend([ins_m, ups_b])
                    redis_updates.append(
                        (sensor_id, station, horodatage, polluant, valeur, unite, str(msg.get("source") or "kafka"))
                    )
                    traites += 1

            exec_psql_batch(sql_statements)
            for item in redis_updates:
                mettre_a_jour_redis(r_client, *item)

            reject_producer.flush()
            consumer.commit()
            print(f"Batch validé -> Mesures traitées: {traites} | Rejets: {rejets}")
    finally:
        r_client.close()
        reject_producer.flush()
        reject_producer.close()
        consumer.close()
        print(f"Arrêt propre. Mesures traitées: {traites} | Rejets: {rejets}")


if __name__ == "__main__":
    main()
