import json
import os
import time
from datetime import datetime, timezone
import pandas as pd
from kafka import KafkaProducer

DATA_FILE = os.getenv("TAXI_DATA_FILE", "data/yellow_tripdata_2024-01.parquet")
TOPIC = os.getenv("KAFKA_TOPIC", "taxi-trips-valid")
DEFAULT_KAFKA = "kafka:9092" if os.path.isdir("/opt/projet_taxi_binome1") else "localhost:9092"
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", DEFAULT_KAFKA)
# Environ un tiers du dataset ; mettre MAX_TRIPS=0 pour tout envoyer.
MAX_TRIPS = int(os.getenv("MAX_TRIPS", "200000"))
STREAM_DELAY = float(os.getenv("STREAM_DELAY", "0.2"))
BATCH_ID = os.getenv("BATCH_ID", datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%M%SZ"))
batch_file = os.path.join(os.path.dirname(DATA_FILE), "..", "output", "current_batch_id.txt")
os.makedirs(os.path.dirname(batch_file), exist_ok=True)
with open(batch_file, "w", encoding="utf-8") as handle:
    handle.write(BATCH_ID)

columns = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
    "fare_amount",
    "passenger_count",
    "payment_type"
]

print("Lecture du fichier NYC TLC...")

df = pd.read_parquet(
    DATA_FILE,
    columns=columns
)

print(f"Lignes initiales : {len(df)}")

df["tpep_pickup_datetime"] = pd.to_datetime(
    df["tpep_pickup_datetime"],
    errors="coerce"
)

df["tpep_dropoff_datetime"] = pd.to_datetime(
    df["tpep_dropoff_datetime"],
    errors="coerce"
)

df = df.dropna(subset=columns)

df = df[
    (df["tpep_pickup_datetime"] >= "2024-01-01") &
    (df["tpep_pickup_datetime"] < "2024-02-01") &
    (df["tpep_dropoff_datetime"] >= df["tpep_pickup_datetime"]) &
    (df["trip_distance"] > 0) &
    (df["fare_amount"] >= 0) &
    (df["passenger_count"].between(1, 8))
]

df = df.sort_values("tpep_pickup_datetime")
if MAX_TRIPS > 0:
    df = df.head(MAX_TRIPS)

print(f"Lignes valides : {len(df)}")

if len(df) == 0:
    print("Aucune donnée valide trouvée.")
    exit()

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

for number, (_, row) in enumerate(df.iterrows(), start=1):

    message = {
        "trip_id": f"TLC_{number:06d}",
        "batch_id": BATCH_ID,
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "pickup_datetime": row["tpep_pickup_datetime"].isoformat(),
        "dropoff_datetime": row["tpep_dropoff_datetime"].isoformat(),
        "pickup_zone_id": int(row["PULocationID"]),
        "dropoff_zone_id": int(row["DOLocationID"]),
        "trip_distance_km": round(
            float(row["trip_distance"]) * 1.60934,
            2
        ),
        "fare_amount": round(float(row["fare_amount"]), 2),
        "passenger_count": int(row["passenger_count"]),
        "payment_type": str(row["payment_type"]),
        "status": "completed"
    }

    producer.send(
        TOPIC,
        key=message["trip_id"],
        value=message
    )

    print(f"Trajet envoyé : {message['trip_id']}")
    if STREAM_DELAY > 0:
        time.sleep(STREAM_DELAY)

producer.flush()
producer.close()

print("Envoi terminé.")
