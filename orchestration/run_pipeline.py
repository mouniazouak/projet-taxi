"""Lance toute la pipeline Binôme 1 dans l'ordre prévu.

Ce lanceur est utilisable localement sur Windows. Les services Docker
(Kafka, MongoDB et PostGIS) doivent être démarrés avant son exécution.
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
PIPELINE_LIMIT = os.getenv("PIPELINE_LIMIT", "988208")


STEPS = [
    ("Lecture des zones géographiques", ["processing/read_zones.py"], {}),
    ("Test Spark/Sedona", ["processing/test_sedona.py"], {}),
    ("Traitement géospatial Sedona", ["processing/sedona_processing.py"], {}),
    ("Chargement PostGIS", ["storage/load_postgis.py"], {}),
    ("Chargement initial MongoDB", ["storage/load_mongodb.py"], {}),
    (
        "Production Kafka",
        ["producer/producer.py"],
        {"MAX_TRIPS": PIPELINE_LIMIT, "KAFKA_TOPIC": "taxi-trips-valid"},
    ),
    (
        "Consommation Kafka vers MongoDB",
        ["consumer/consumer_mongodb.py"],
        {
            "MAX_MESSAGES": PIPELINE_LIMIT,
            "MAX_PROCESSING_ROWS": PIPELINE_LIMIT,
            "KAFKA_TOPIC": "taxi-trips-valid",
            "KAFKA_GROUP_ID": "binome1-orchestrated",
            "MONGO_URI": "mongodb://127.0.0.1:27017/",
        },
    ),
    ("Génération de la carte Kepler.gl", ["visualization/kepler_map.py"], {}),
    ("Génération des indicateurs historiques", ["processing/generate_analytics.py"], {}),
    ("Vérification PostGIS/MongoDB", ["quality/verify_storage.py"], {}),
]


def run_step(title: str, script: str, variables: dict[str, str], dry_run: bool) -> None:
    command = [sys.executable, script]
    print(f"\n===== {title} =====")
    print("Commande :", " ".join(command))
    if dry_run:
        return

    environment = os.environ.copy()
    environment.update(variables)

    # Spark utilise parfois un JAVA_HOME différent de `java` dans le PATH.
    # On force Java 21 et l'outil Hadoop local si ces installations existent.
    java_home = Path(r"C:\Program Files\Eclipse Adoptium\jdk-21.0.13.9-hotspot")
    hadoop_home = ROOT / "tools" / "hadoop-3.4.0"
    if java_home.exists():
        environment["JAVA_HOME"] = str(java_home)
        environment["PATH"] = f"{java_home / 'bin'};{environment['PATH']}"
    if (hadoop_home / "bin" / "winutils.exe").exists():
        environment["HADOOP_HOME"] = str(hadoop_home)
        environment["PATH"] = f"{hadoop_home / 'bin'};{environment['PATH']}"

    subprocess.run(command, cwd=ROOT, env=environment, check=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Orchestrateur local de la pipeline taxi")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="affiche les étapes sans les exécuter",
    )
    args = parser.parse_args()

    print(f"Projet : {ROOT}")
    print("Vérifiez que Kafka, MongoDB et PostGIS sont démarrés.")
    try:
        for title, scripts, variables in STEPS:
            run_step(title, scripts[0], variables, args.dry_run)
    except subprocess.CalledProcessError as error:
        print(f"\nÉCHEC : l'étape s'est arrêtée avec le code {error.returncode}.")
        raise SystemExit(error.returncode) from error

    print("\n===== PIPELINE TERMINÉE =====")
    print("Résultats attendus : data/processed_trips.parquet et visualization/carte_taxi.html")


if __name__ == "__main__":
    main()
