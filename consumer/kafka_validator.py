"""Validation Kafka : raw -> valid ou DLQ.

Le topic historique `taxi-trips-valid` est conservé comme sortie valide.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from datetime import datetime

from kafka import KafkaConsumer, KafkaProducer


DEFAULT_KAFKA = "kafka:9092" if os.path.isdir("/opt/projet_taxi_binome1") else "localhost:9092"
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", DEFAULT_KAFKA)
RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "taxi-trips-raw")
VALID_TOPIC = os.getenv("KAFKA_VALID_TOPIC", "taxi-trips-valid")
DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "taxi-trips-dlq")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "binome1-kafka-validator")
MAX_MESSAGES = int(os.getenv("MAX_MESSAGES", "200000"))
BATCH_FILE = Path("output/current_batch_id.txt")
EXPECTED_BATCH_ID = os.getenv("BATCH_ID")
if not EXPECTED_BATCH_ID and BATCH_FILE.exists():
    EXPECTED_BATCH_ID = BATCH_FILE.read_text(encoding="utf-8").strip()


def validate(trip: dict) -> tuple[bool, str]:
    required = (
        "trip_id", "batch_id", "event_timestamp", "pickup_datetime", "dropoff_datetime", "pickup_zone_id",
        "dropoff_zone_id", "trip_distance_km", "fare_amount", "passenger_count",
    )
    missing = [field for field in required if field not in trip or trip[field] in (None, "")]
    if missing:
        return False, f"champs absents: {', '.join(missing)}"
    try:
        pickup = datetime.fromisoformat(trip["pickup_datetime"])
        dropoff = datetime.fromisoformat(trip["dropoff_datetime"])
        if dropoff < pickup:
            return False, "dropoff avant pickup"
        if float(trip["trip_distance_km"]) <= 0:
            return False, "distance non positive"
        if float(trip["fare_amount"]) < 0:
            return False, "tarif négatif"
        if not 1 <= int(trip["passenger_count"]) <= 8:
            return False, "nombre de passagers invalide"
        int(trip["pickup_zone_id"])
        int(trip["dropoff_zone_id"])
    except (TypeError, ValueError):
        return False, "type ou date invalide"
    return True, "ok"


consumer = KafkaConsumer(
    RAW_TOPIC,
    bootstrap_servers=BOOTSTRAP,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
)

print(f"Validation Kafka : {RAW_TOPIC} -> {VALID_TOPIC} / {DLQ_TOPIC}")
if EXPECTED_BATCH_ID:
    print(f"Filtre batch actif : {EXPECTED_BATCH_ID}")
processed = 0
valid_count = 0
invalid_count = 0

try:
    for message in consumer:
        trip = message.value
        if EXPECTED_BATCH_ID and trip.get("batch_id") != EXPECTED_BATCH_ID:
            continue
        ok, reason = validate(trip)
        if ok:
            producer.send(VALID_TOPIC, key=str(trip["trip_id"]), value=trip)
            valid_count += 1
        else:
            rejected = {"trip": trip, "error": reason, "source_topic": RAW_TOPIC}
            producer.send(DLQ_TOPIC, key=str(trip.get("trip_id", "unknown")), value=rejected)
            invalid_count += 1
        processed += 1
        if MAX_MESSAGES and processed >= MAX_MESSAGES:
            break
    producer.flush()
finally:
    consumer.close()
    producer.close()

print(f"Messages validés : {valid_count}")
print(f"Messages envoyés en DLQ : {invalid_count}")
