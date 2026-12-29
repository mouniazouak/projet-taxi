import pandas as pd
import psycopg2
import os
from datetime import datetime, timezone
from psycopg2.extras import execute_values

INPUT_FILE = "data/processed_trips.parquet"

print("Lecture du fichier traité...")

df = pd.read_parquet(INPUT_FILE)

print(f"Nombre de lignes : {len(df)}")
batch_id = os.getenv("BATCH_ID", datetime.now(timezone.utc).strftime("batch_%Y%m%dT%H%M%SZ"))

connection = psycopg2.connect(
    host=os.getenv("POSTGIS_HOST", "postgis-taxi" if os.path.isdir("/opt/projet_taxi_binome1") else "localhost"),
    port=int(os.getenv("POSTGIS_PORT", "5432" if os.path.isdir("/opt/projet_taxi_binome1") else "5433")),
    database="taxi_db",
    user="taxi_user",
    password="taxi_password"
)

cursor = connection.cursor()

cursor.execute("CREATE EXTENSION IF NOT EXISTS postgis")

cursor.execute("""
    CREATE TABLE IF NOT EXISTS taxi_trips (
        id SERIAL PRIMARY KEY,
        tpep_pickup_datetime TIMESTAMP,
        pulocationid INTEGER,
        pickup_zone TEXT,
        pickup_borough TEXT,
        trip_distance DOUBLE PRECISION,
        fare_amount DOUBLE PRECISION,
        passenger_count INTEGER
    )
""")
cursor.execute("ALTER TABLE taxi_trips ADD COLUMN IF NOT EXISTS batch_id TEXT")
cursor.execute("""
    CREATE TABLE IF NOT EXISTS taxi_batch_trip_links (
        batch_id TEXT NOT NULL,
        trip_id TEXT NOT NULL,
        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (batch_id, trip_id)
    )
""")

cursor.execute("TRUNCATE TABLE taxi_trips")

rows = []

for row in df.itertuples(index=False):
    rows.append((
        row.tpep_pickup_datetime.to_pydatetime(),
        int(row.PULocationID),
        row.pickup_zone,
        row.pickup_borough,
        float(row.trip_distance),
        float(row.fare_amount),
        int(row.passenger_count),
        batch_id
    ))

insert_query = """
    INSERT INTO taxi_trips (
        tpep_pickup_datetime,
        pulocationid,
        pickup_zone,
        pickup_borough,
        trip_distance,
        fare_amount,
        passenger_count,
        batch_id
    ) VALUES %s
"""

execute_values(
    cursor,
    insert_query,
    rows,
    page_size=1000
)

link_rows = [(batch_id, f"BATCH_{number:06d}") for number in range(1, len(df) + 1)]
execute_values(
    cursor,
    """
    INSERT INTO taxi_batch_trip_links (batch_id, trip_id)
    VALUES %s
    ON CONFLICT (batch_id, trip_id) DO NOTHING
    """,
    link_rows,
    page_size=1000,
)

connection.commit()

cursor.close()
connection.close()

print("Connexion à PostGIS réussie.")
print("Données enregistrées dans la table taxi_trips.")
