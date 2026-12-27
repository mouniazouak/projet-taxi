"""Génère des indicateurs historiques et un GeoJSON pour la visualisation.

Les fichiers sont écrits dans ``output/analytics`` sans modifier les tables
PostGIS ou la collection MongoDB existantes.
"""

from __future__ import annotations

from pathlib import Path

import geopandas as gpd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd


ROOT = Path(__file__).resolve().parents[1]
TRIPS_FILE = ROOT / "data" / "processed_trips.parquet"
ZONES_FILE = ROOT / "data" / "taxi_zones" / "taxi_zones" / "taxi_zones.shp"
OUT = ROOT / "output" / "analytics"


def save_chart(path: Path, title: str, x: pd.Series, y: pd.Series, xlabel: str, ylabel: str) -> None:
    fig, ax = plt.subplots(figsize=(10, 4.5))
    ax.bar(x.astype(str), y)
    ax.set_title(title)
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.tick_params(axis="x", rotation=45)
    fig.tight_layout()
    fig.savefig(path, dpi=140)
    plt.close(fig)


def main() -> None:
    if not TRIPS_FILE.exists():
        raise SystemExit(f"Fichier absent : {TRIPS_FILE}")

    OUT.mkdir(parents=True, exist_ok=True)
    df = pd.read_parquet(TRIPS_FILE)
    df["pickup_datetime"] = pd.to_datetime(df["tpep_pickup_datetime"], errors="coerce")
    df = df.dropna(subset=["pickup_datetime"])

    by_day = df.assign(pickup_day=df["pickup_datetime"].dt.date).groupby("pickup_day").size().rename("trip_count").reset_index()
    by_hour = df.assign(pickup_hour=df["pickup_datetime"].dt.hour).groupby("pickup_hour").size().rename("trip_count").reset_index()
    by_zone = df.groupby(["PULocationID", "pickup_zone", "pickup_borough"], dropna=False).size().rename("trip_count").reset_index()
    by_distance = df.assign(distance_bucket=pd.cut(df["trip_distance"], [-1, 2, 5, 10, float("inf")], labels=["0-2 km", "2-5 km", "5-10 km", ">10 km"])).groupby("distance_bucket", observed=False).size().rename("trip_count").reset_index()

    by_day.to_csv(OUT / "stats_by_day.csv", index=False)
    by_hour.to_csv(OUT / "stats_by_hour.csv", index=False)
    by_zone.to_csv(OUT / "stats_by_zone.csv", index=False)
    by_distance.to_csv(OUT / "stats_by_distance.csv", index=False)

    save_chart(OUT / "chart_daily.png", "Nombre de courses par jour", by_day["pickup_day"], by_day["trip_count"], "Jour", "Courses")
    save_chart(OUT / "chart_hourly.png", "Nombre de courses par heure", by_hour["pickup_hour"], by_hour["trip_count"], "Heure", "Courses")
    save_chart(OUT / "chart_distances.png", "Répartition par distance", by_distance["distance_bucket"], by_distance["trip_count"], "Distance", "Courses")

    if ZONES_FILE.exists():
        zones = gpd.read_file(ZONES_FILE).to_crs(epsg=4326)
        zones = zones.rename(columns={"LocationID": "PULocationID"})
        zone_map = zones.merge(by_zone[["PULocationID", "trip_count"]], on="PULocationID", how="left")
        zone_map["trip_count"] = zone_map["trip_count"].fillna(0).astype(int)
        zone_map.to_file(OUT / "zones_stats.geojson", driver="GeoJSON")

    print(f"Analytics générées dans : {OUT}")
    print(f"Courses analysées : {len(df)}")


if __name__ == "__main__":
    main()
