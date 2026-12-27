"""Orchestrateur consolidé : sample pour le pilote, full pour toutes les lignes."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def run(title: str, script: str, env: dict[str, str]) -> None:
    print(f"\n===== {title} =====")
    child_env = os.environ.copy()
    child_env.update(env)
    subprocess.run([sys.executable, script], cwd=ROOT, env=child_env, check=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["sample", "full"], default="sample")
    parser.add_argument("--sample-size", type=int, default=988208)
    parser.add_argument("--stream-delay", type=float, default=0.0)
    args = parser.parse_args()

    if args.mode == "sample" and args.sample_size <= 0:
        raise SystemExit("sample-size doit être supérieur à zéro")

    batch_id = datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%M%SZ")
    limit = str(args.sample_size if args.mode == "sample" else 0)
    env = {
        "BATCH_ID": batch_id,
        "MAX_TRIPS": limit,
        "MAX_MESSAGES": limit,
        "MAX_PROCESSING_ROWS": limit,
        "STREAM_DELAY": str(args.stream_delay),
        "KAFKA_TOPIC": "taxi-trips-valid",
    }

    run("Pré-vérification", "processing/precheck_pipeline.py", env)
    run("Validation du dataset", "processing/validate_dataset.py", env)
    run("Traitement Sedona", "processing/sedona_processing.py", env)
    run("Chargement PostGIS", "storage/load_postgis.py", env)
    run("Chargement MongoDB batch", "storage/load_mongodb.py", env)
    run("Production Kafka", "producer/producer.py", env)
    run("Consumer Kafka vers MongoDB", "consumer/consumer_mongodb.py", env)
    run("Visualisation Kepler.gl", "visualization/kepler_map.py", env)
    print(f"\nPIPELINE BATCH TERMINEE : {batch_id}")


if __name__ == "__main__":
    main()
