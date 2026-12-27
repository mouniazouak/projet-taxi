"""Validation légère et traçable du fichier NYC TLC avant traitement."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
input_file = ROOT / os.getenv("TAXI_DATA_FILE", "data/yellow_tripdata_2024-01.parquet")
output_dir = ROOT / "output" / "batches"
output_dir.mkdir(parents=True, exist_ok=True)
batch_id = os.getenv("BATCH_ID", datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%M%SZ"))

columns = [
    "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID",
    "DOLocationID", "trip_distance", "fare_amount", "passenger_count",
]
df = pd.read_parquet(input_file, columns=columns)
initial_count = len(df)
df["tpep_pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
df["tpep_dropoff_datetime"] = pd.to_datetime(df["tpep_dropoff_datetime"], errors="coerce")
valid = df.dropna(subset=columns)
valid = valid[
    (valid["tpep_dropoff_datetime"] >= valid["tpep_pickup_datetime"])
    & (valid["trip_distance"] > 0)
    & (valid["fare_amount"] >= 0)
    & (valid["passenger_count"].between(1, 8))
]

manifest = {
    "batch_id": batch_id,
    "dataset": str(input_file),
    "created_at": datetime.now(timezone.utc).isoformat(),
    "initial_count": initial_count,
    "valid_count": int(len(valid)),
    "rejected_count": int(initial_count - len(valid)),
    "status": "validated",
}
manifest_file = output_dir / f"{batch_id}_manifest.json"
manifest_file.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
print(json.dumps(manifest, ensure_ascii=False))
print(f"Manifest : {manifest_file}")
