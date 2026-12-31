import pandas as pd
import geopandas as gpd
import os
from pymongo import MongoClient
from keplergl import KeplerGl

print("Préparation de la carte...")

DEFAULT_MONGO = "mongodb://mongodb-taxi:27017/" if os.path.isdir("/opt/projet_taxi_binome1") else "mongodb://127.0.0.1:27017/"
MONGO_URI = os.getenv("MONGO_URI", DEFAULT_MONGO)
MAX_VISUALIZATION_ROWS = int(os.getenv("MAX_VISUALIZATION_ROWS", "200000"))

try:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    collection = client["taxi_db"]["taxi_trips"]
    query = {"trip_id": {"$regex": "^TLC_"}}
    batch_id = os.getenv("BATCH_ID")
    if batch_id:
        query["batch_id"] = batch_id
    projection = {
        "_id": 0,
        "trip_id": 1,
        "batch_id": 1,
        "pickup_datetime": 1,
        "pickup_zone_id": 1,
        "trip_distance_km": 1,
        "fare_amount": 1,
        "passenger_count": 1,
    }
    trips = pd.DataFrame(list(collection.find(query, projection).limit(MAX_VISUALIZATION_ROWS)))
    client.close()
    if trips.empty:
        raise RuntimeError("Aucun trajet Kafka trouvé dans MongoDB")
    trips["PULocationID"] = trips["pickup_zone_id"]
    print(f"Source MongoDB : {len(trips)} trajets Kafka")
except Exception as exc:
    print(f"MongoDB indisponible ({exc}), utilisation du fichier traité.")
    trips = pd.read_parquet("data/processed_trips.parquet")
    print(f"Source Parquet : {len(trips)} trajets")

zones = gpd.read_file(
    "data/taxi_zones/taxi_zones/taxi_zones.shp"
)

# Calcul des centres des zones
zones = zones.to_crs("EPSG:2263")
zones["geometry"] = zones.geometry.centroid
zones = zones.to_crs("EPSG:4326")

zones["pickup_longitude"] = zones.geometry.x
zones["pickup_latitude"] = zones.geometry.y

zones = zones[
    ["LocationID", "pickup_longitude", "pickup_latitude"]
]

# Association entre les courses et les zones
trips = trips.merge(
    zones,
    left_on="PULocationID",
    right_on="LocationID",
    how="left"
)

trips = trips.dropna(
    subset=["pickup_longitude", "pickup_latitude"]
)

carte = KeplerGl(
    height=700,
    data={"courses_taxi": trips}
)

carte.save_to_html(
    file_name="visualization/carte_taxi.html"
)

print("Carte créée avec succès.")
print("Fichier : visualization/carte_taxi.html")
