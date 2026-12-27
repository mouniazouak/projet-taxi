"""Pré-vérification des fichiers et services de la pipeline."""

import os
import socket
from pathlib import Path

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
DATA_FILE = ROOT / os.getenv("TAXI_DATA_FILE", "data/yellow_tripdata_2024-01.parquet")
ZONES_FILE = ROOT / "data/taxi_zones/taxi_zones/taxi_zones.shp"


def check_host(name: str, port: int) -> str:
    try:
        socket.create_connection((name, port), timeout=3).close()
        return "OK"
    except OSError as error:
        return f"KO ({error})"


print("=== PRECHECK PIPELINE ===")
print(f"Dataset : {DATA_FILE}")
print(f"Dataset présent : {'OK' if DATA_FILE.exists() else 'KO'}")
print(f"Zones présentes : {'OK' if ZONES_FILE.exists() else 'KO'}")

if DATA_FILE.exists():
    print(f"Lignes initiales : {len(pd.read_parquet(DATA_FILE, columns=['PULocationID']))}")

IN_DOCKER = Path("/opt/projet_taxi_binome1").exists()
KAFKA_DEFAULT_HOST = "kafka" if IN_DOCKER else "localhost"
MONGO_DEFAULT_HOST = "mongodb-taxi" if IN_DOCKER else "127.0.0.1"
POSTGIS_DEFAULT_HOST = "postgis-taxi" if IN_DOCKER else "localhost"
POSTGIS_DEFAULT_PORT = "5432" if IN_DOCKER else "5433"

for host, port in [
    (os.getenv("KAFKA_HOST", KAFKA_DEFAULT_HOST), int(os.getenv("KAFKA_PORT", "9092"))),
    (os.getenv("MONGO_HOST", MONGO_DEFAULT_HOST), int(os.getenv("MONGO_PORT", "27017"))),
    (os.getenv("POSTGIS_HOST", POSTGIS_DEFAULT_HOST), int(os.getenv("POSTGIS_PORT", POSTGIS_DEFAULT_PORT))),
]:
    print(f"{host}:{port} : {check_host(host, port)}")

if not DATA_FILE.exists() or not ZONES_FILE.exists():
    raise SystemExit("PRECHECK FAILED : fichier de données ou zones absent")

print("PRECHECK OK")
