import pandas as pd
import os
from datetime import datetime, timezone
from pymongo import MongoClient, UpdateOne

print("Lecture du fichier traité...")

df = pd.read_parquet("data/processed_trips.parquet")

# Le fichier traité ne contient pas toujours l'identifiant Kafka.
# On crée un identifiant stable pour les documents chargés en batch.
if "trip_id" not in df.columns:
    df.insert(
        0,
        "trip_id",
        [f"BATCH_{number:06d}" for number in range(1, len(df) + 1)],
    )

df["tpep_pickup_datetime"] = df["tpep_pickup_datetime"].astype(str)
df["PULocationID"] = df["PULocationID"].fillna(0).astype(int)
df["trip_distance"] = df["trip_distance"].fillna(0).astype(float)
df["fare_amount"] = df["fare_amount"].fillna(0).astype(float)
df["passenger_count"] = df["passenger_count"].fillna(0).astype(int)

df = df.where(pd.notnull(df), None)
documents = df.to_dict("records")
batch_id = os.getenv("BATCH_ID", datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%M%SZ"))
for document in documents:
    document["batch_id"] = batch_id

default_mongo = "mongodb://mongodb-taxi:27017/" if os.path.isdir("/opt/projet_taxi_binome1") else "mongodb://127.0.0.1:27017/"
client = MongoClient(os.getenv("MONGO_URI", default_mongo))

db = client["taxi_db"]
collection = db["taxi_trips"]
batch_links = db["taxi_batch_trip_links"]

collection.delete_many({})
collection.insert_many(documents)

batch_links.create_index([("batch_id", 1), ("trip_id", 1)], unique=True)
batch_links.bulk_write([
    UpdateOne(
        {"batch_id": batch_id, "trip_id": document["trip_id"]},
        {"$set": {"batch_id": batch_id, "trip_id": document["trip_id"]}},
        upsert=True,
    )
    for document in documents
])

collection.create_index("PULocationID")
collection.create_index("pickup_borough")

print("Connexion à MongoDB réussie.")
print("Documents enregistrés :", collection.count_documents({}))

client.close()
