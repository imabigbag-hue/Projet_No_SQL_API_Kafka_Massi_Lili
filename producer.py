import argparse
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError


def parse_sensor_ids(raw_ids: str | None) -> list[int] | None:
    if not raw_ids:
        return None
    ids = []
    for part in raw_ids.split(","):
        part = part.strip()
        if part.isdigit():
            ids.append(int(part))
    return ids if ids else None


def extract_sensor_id_from_filename(filename: str) -> int | None:
    match = re.match(r"^capteur_(\d+)_", filename)
    return int(match.group(1)) if match else None


def discover_simulation_files(sim_dir: Path, sensor_ids: list[int] | None) -> list[tuple[int, Path]]:
    if not sim_dir.exists() or not sim_dir.is_dir():
        raise FileNotFoundError(f"Dossier de simulation introuvable : {sim_dir}")

    pairs: list[tuple[int, Path]] = []
    for file_path in sorted(sim_dir.glob("capteur_*.jsonl")):
        sid = extract_sensor_id_from_filename(file_path.name)
        if sid is None:
            continue
        if sensor_ids is not None and sid not in sensor_ids:
            continue
        pairs.append((sid, file_path))

    return pairs


def validate_record(record: Any) -> tuple[bool, str]:
    if not isinstance(record, dict):
        return False, "Le message JSON n'est pas un objet"
    if "value" not in record or record["value"] is None:
        return False, "Champ 'value' manquant ou null"
    if not isinstance(record["value"], (int, float)) or isinstance(record["value"], bool):
        return False, "Champ 'value' non numérique"
    period = record.get("period")
    if not isinstance(period, dict):
        return False, "Champ 'period' manquant ou invalide"
    dt_from = period.get("datetimeFrom")
    if not isinstance(dt_from, dict) or not dt_from.get("utc"):
        return False, "Champ 'period.datetimeFrom.utc' manquant"
    return True, ""


def create_producer(bootstrap_servers: str) -> KafkaProducer:
    servers = [s.strip() for s in bootstrap_servers.split(",") if s.strip()]
    return KafkaProducer(
        bootstrap_servers=servers,
        key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=3,
    )


def run_simulation(
    producer: KafkaProducer,
    sim_dir: Path,
    topic_raw: str,
    topic_rejects: str,
    sensor_ids: list[int] | None,
    delay: float,
    limit: int | None,
) -> None:
    files = discover_simulation_files(sim_dir, sensor_ids)
    if not files:
        print(f"Aucun fichier capteur_*.jsonl trouvé dans {sim_dir}", file=sys.stderr)
        sys.exit(1)

    print(f"Fichiers chargés ({len(files)}) :")
    for sid, path in files:
        print(f"  - Capteur {sid} -> {path.name}")

    sent_count = 0
    rejected_count = 0

    for sid, file_path in files:
        with file_path.open("r", encoding="utf-8", errors="replace") as f:
            for line_num, raw_line in enumerate(f, start=1):
                line = raw_line.strip()
                if not line:
                    continue

                try:
                    payload = json.loads(line)
                except json.JSONDecodeError as exc:
                    rejected_count += 1
                    reject_msg = {
                        "sensor_id": sid,
                        "source": "simulation",
                        "file": file_path.name,
                        "line": line_num,
                        "reason": f"JSONDecodeError: {exc}",
                        "raw_line": line,
                    }
                    producer.send(topic_rejects, key=sid, value=reject_msg)
                    continue

                is_valid, reason = validate_record(payload)
                if not is_valid:
                    rejected_count += 1
                    reject_msg = {
                        "sensor_id": sid,
                        "source": "simulation",
                        "file": file_path.name,
                        "line": line_num,
                        "reason": reason,
                        "payload": payload,
                    }
                    producer.send(topic_rejects, key=sid, value=reject_msg)
                    continue

                enriched = {
                    "sensor_id": sid,
                    "source": "simulation",
                    "timestamp_utc": payload["period"]["datetimeFrom"]["utc"],
                    "timestamp_local": payload["period"].get("datetimeFrom", {}).get("local"),
                    "parameter": payload.get("parameter", {}).get("name"),
                    "units": payload.get("parameter", {}).get("units"),
                    "value": payload["value"],
                    "raw": payload,
                }

                try:
                    future = producer.send(topic_raw, key=sid, value=enriched)
                    future.get(timeout=10)
                    sent_count += 1
                    if sent_count % 50 == 0 or sent_count <= 5:
                        print(
                            f"[{sent_count}] Envoyé -> {topic_raw} | capteur={sid} | "
                            f"param={enriched['parameter']} | val={enriched['value']} | "
                            f"ts={enriched['timestamp_utc']}"
                        )
                except KafkaError as exc:
                    print(f"Erreur d'envoi Kafka (ligne {line_num}, capteur {sid}) : {exc}", file=sys.stderr)

                if limit is not None and sent_count >= limit:
                    producer.flush()
                    print(f"Limite atteinte ({limit} messages). Envoyés: {sent_count}, Rejetés: {rejected_count}")
                    return

                if delay > 0:
                    time.sleep(delay)

    producer.flush()
    print(f"Simulation terminée. Envoyés: {sent_count}, Rejetés: {rejected_count}")


def main() -> None:
    load_dotenv()

    parser = argparse.ArgumentParser(description="Producteur Kafka OpenAQ (simulation ou live)")
    parser.add_argument(
        "--simulation",
        action="store_true",
        help="Lit les fichiers JSONL locaux dans ./data/simulation",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.05,
        help="Pause en secondes entre deux messages en simulation (défaut: 0.05)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Nombre maximum de messages valides à envoyer (utile pour tester)",
    )
    parser.add_argument(
        "--sim-dir",
        type=str,
        default="./data/simulation",
        help="Chemin vers le dossier de simulation",
    )
    args = parser.parse_args()

    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic_raw = os.getenv("KAFKA_TOPIC_RAW", "openaq.mesures")
    topic_rejects = os.getenv("KAFKA_TOPIC_REJECTS", "openaq.rejets")
    sensor_ids = parse_sensor_ids(os.getenv("SENSOR_IDS"))

    producer = create_producer(bootstrap_servers)

    try:
        if args.simulation or os.getenv("BATCH_MODE", "").lower() == "simulation":
            run_simulation(
                producer=producer,
                sim_dir=Path(args.sim_dir),
                topic_raw=topic_raw,
                topic_rejects=topic_rejects,
                sensor_ids=sensor_ids,
                delay=args.delay,
                limit=args.limit,
            )
        else:
            print("Mode live non encore activé : lancez avec --simulation ou réglez BATCH_MODE=simulation.")
            sys.exit(1)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()