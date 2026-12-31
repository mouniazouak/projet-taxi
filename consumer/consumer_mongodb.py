import json
import os
from pathlib import Path

from kafka import KafkaConsumer
from pymongo import MongoClient


TOPIC = os.getenv("KAFKA_TOPIC", "taxi-trips-valid")
DEFAULT_KAFKA = "kafka:9092" if os.path.isdir("/opt/projet_taxi_binome1") else "localhost:9092"
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", DEFAULT_KAFKA)
DEFAULT_MONGO = "mongodb://mongodb-taxi:27017/" if os.path.isdir("/opt/projet_taxi_binome1") else "mongodb://127.0.0.1:27017/"
MONGO_URI = os.getenv("MONGO_URI", DEFAULT_MONGO)
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "binome1-mongodb-writer")
# Environ un tiers du dataset ; mettre MAX_MESSAGES=0 pour tout consommer.
MAX_MESSAGES = int(os.getenv("MAX_MESSAGES", "988208"))
BATCH_FILE = Path("output/current_batch_id.txt")
EXPECTED_BATCH_ID = os.getenv("BATCH_ID")
if not EXPECTED_BATCH_ID and BATCH_FILE.exists():
    EXPECTED_BATCH_ID = BATCH_FILE.read_text(encoding="utf-8").strip()

print("Connexion à MongoDB...")
client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
client.admin.command("ping")
collection = client["taxi_db"]["taxi_trips"]
batch_links = client["taxi_db"]["taxi_batch_trip_links"]
batch_links.create_index([("batch_id", 1), ("trip_id", 1)], unique=True)
collection.create_index(
    "trip_id",
    unique=True,
    partialFilterExpression={"trip_id": {"$type": "string"}},
)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

print(f"Lecture du topic Kafka : {TOPIC}")
if EXPECTED_BATCH_ID:
    print(f"Filtre batch actif : {EXPECTED_BATCH_ID}")

processed = 0

try:
    for message in consumer:
        trip = message.value
        trip_id = trip.get("trip_id")
        if not trip_id:
            print("Message ignoré : trip_id absent")
            continue
        if EXPECTED_BATCH_ID and trip.get("batch_id") != EXPECTED_BATCH_ID:
            continue
        collection.replace_one({"trip_id": trip_id}, trip, upsert=True)
        batch_id = trip.get("batch_id")
        if batch_id:
            batch_links.update_one(
                {"batch_id": batch_id, "trip_id": trip_id},
                {"$set": {"batch_id": batch_id, "trip_id": trip_id}},
                upsert=True,
            )
        print(f"Course enregistrée : {trip_id}")
        processed += 1
        if MAX_MESSAGES and processed >= MAX_MESSAGES:
            print(f"Limite atteinte : {MAX_MESSAGES} message(s).")
            break
except KeyboardInterrupt:
    print("Arrêt demandé par l'utilisateur.")
finally:
    consumer.close()
    client.close()
    print("Consumer Kafka/MongoDB arrêté.")
