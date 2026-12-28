"""Workflow DolphinScheduler de la pipeline géospatiale des taxis.

Le projet doit être accessible par le Worker DolphinScheduler via TAXI_PROJECT_DIR.
Exemple Linux : TAXI_PROJECT_DIR=/opt/projet-taxi python orchestration/dolphinscheduler_pipeline.py
"""

from __future__ import annotations

import os

from pydolphinscheduler.core.workflow import Workflow
from pydolphinscheduler.tasks.shell import Shell


PROJECT_DIR = os.getenv("TAXI_PROJECT_DIR", "/opt/projet-taxi")
PYTHON = os.getenv("TAXI_PYTHON", "python3")
# Environ un tiers du dataset NYC TLC utilisé dans le projet.
PIPELINE_LIMIT = os.getenv("PIPELINE_LIMIT", "988208")


def command(script: str, extra: str = "") -> str:
    suffix = f" {extra}" if extra else ""
    return f"cd {PROJECT_DIR} && {PYTHON} {script}{suffix}"


def command_with_env(script: str, variables: dict[str, str]) -> str:
    exports = " ".join(f'{key}="{value}"' for key, value in variables.items())
    return f"cd {PROJECT_DIR} && export {exports} && {PYTHON} {script}"


with Workflow(
    name="taxi_geospatial_pipeline_binome1",
    description="Orchestration complète Kafka, Sedona, PostGIS, MongoDB et Kepler.gl",
) as workflow:
    read_zones = Shell(
        name="read_taxi_zones",
        command=command("processing/read_zones.py"),
    )
    test_sedona = Shell(
        name="test_sedona",
        command=command("processing/test_sedona.py"),
    )
    process_sedona = Shell(
        name="process_geospatial_data",
        command=command("processing/sedona_processing.py"),
    )
    load_postgis = Shell(
        name="load_postgis",
        command=command("storage/load_postgis.py"),
    )
    load_mongodb = Shell(
        name="load_mongodb_batch",
        command=command("storage/load_mongodb.py"),
    )
    produce_kafka = Shell(
        name="produce_kafka_trips",
        command=command_with_env(
            "producer/producer.py",
            {"MAX_TRIPS": PIPELINE_LIMIT, "KAFKA_TOPIC": "taxi-trips-valid"},
        ),
    )
    consume_mongodb = Shell(
        name="consume_kafka_to_mongodb",
        command=command_with_env(
            "consumer/consumer_mongodb.py",
            {
                "MAX_MESSAGES": PIPELINE_LIMIT,
                "MAX_PROCESSING_ROWS": PIPELINE_LIMIT,
                "KAFKA_TOPIC": "taxi-trips-valid",
                "KAFKA_GROUP_ID": "binome1-dolphinscheduler",
                "MONGO_URI": "mongodb://mongodb-taxi:27017/",
            },
        ),
    )
    generate_map = Shell(
        name="generate_kepler_map",
        command=command("visualization/kepler_map.py"),
    )
    generate_analytics = Shell(
        name="generate_historical_analytics",
        command=command("processing/generate_analytics.py"),
    )
    verify_storage = Shell(
        name="verify_storage_consistency",
        command=command("quality/verify_storage.py"),
    )

    read_zones >> test_sedona >> process_sedona >> load_postgis >> load_mongodb
    load_mongodb >> produce_kafka >> consume_mongodb >> generate_map >> generate_analytics >> verify_storage


if __name__ == "__main__":
    workflow.submit()
