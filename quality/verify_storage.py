"""Vérifie la cohérence entre PostGIS et MongoDB sans modifier les données."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import psycopg2
from pymongo import MongoClient


IN_DOCKER = Path("/opt/projet_taxi_binome1").exists()
PG_HOST = os.getenv("POSTGIS_HOST", "postgis-taxi" if IN_DOCKER else "localhost")
PG_PORT = int(os.getenv("POSTGIS_PORT", "5432" if IN_DOCKER else "5433"))
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb-taxi:27017/" if IN_DOCKER else "mongodb://127.0.0.1:27017/")
OUT = Path(__file__).resolve().parents[1] / "output" / "quality"


def timed(label: str, function):
    start = time.perf_counter()
    value = function()
    return value, round((time.perf_counter() - start) * 1000, 3)


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    with psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        database="taxi_db",
        user="taxi_user",
        password=os.getenv("POSTGIS_PASSWORD", "taxi_password"),
    ) as conn:
        with conn.cursor() as cur:
            pg_count, pg_ms = timed("postgis", lambda: (cur.execute("SELECT COUNT(*) FROM taxi_trips"), cur.fetchone()[0])[1])

    client = MongoClient(MONGO_URI)
    collection = client["taxi_db"]["taxi_trips"]
    mongo_count, mongo_ms = timed("mongo", lambda: collection.count_documents({}))
    distinct_ids = collection.distinct("trip_id")
    duplicate_count = mongo_count - len(distinct_ids)
    client.close()

    result = {
        "postgis_count": pg_count,
        "mongodb_count": mongo_count,
        "counts_match": pg_count == mongo_count,
        "mongodb_duplicate_trip_ids": duplicate_count,
        "postgis_query_ms": pg_ms,
        "mongodb_query_ms": mongo_ms,
        "status": "OK" if pg_count == mongo_count and duplicate_count == 0 else "CHECK_REQUIRED",
    }
    path = OUT / "storage_verification.json"
    path.write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
