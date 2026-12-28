"""Dashboard Streamlit basé sur les résultats analytiques sauvegardés."""

from pathlib import Path

import pandas as pd
import streamlit as st


ROOT = Path(__file__).resolve().parents[1]
ANALYTICS = ROOT / "output" / "analytics"

st.set_page_config(page_title="NYC Taxi Pipeline", layout="wide")
st.title("NYC Taxi — Analyse de la pipeline")
st.caption("Résultats générés par Kafka, Sedona, PostGIS et MongoDB")

day = pd.read_csv(ANALYTICS / "stats_by_day.csv")
hour = pd.read_csv(ANALYTICS / "stats_by_hour.csv")
distance = pd.read_csv(ANALYTICS / "stats_by_distance.csv")
zones = pd.read_csv(ANALYTICS / "stats_by_zone.csv")

total = int(day["trip_count"].sum())
avg_distance = float(zones.get("trip_distance", pd.Series(dtype=float)).mean()) if "trip_distance" in zones else None

col1, col2, col3 = st.columns(3)
col1.metric("Courses analysées", f"{total:,}")
col2.metric("Zones actives", f"{zones['PULocationID'].nunique():,}")
col3.metric("Distance moyenne", f"{avg_distance:.2f} km" if avg_distance is not None else "Voir les données")

left, right = st.columns(2)
with left:
    st.subheader("Courses par heure")
    st.bar_chart(hour.set_index("pickup_hour")["trip_count"])
with right:
    st.subheader("Courses par distance")
    st.bar_chart(distance.set_index("distance_bucket")["trip_count"])

st.subheader("Top 15 zones de départ")
st.dataframe(zones.sort_values("trip_count", ascending=False).head(15), use_container_width=True)

geojson = ANALYTICS / "zones_stats.geojson"
if geojson.exists():
    st.subheader("Zones de taxi")
    st.map(pd.DataFrame())
    st.caption(f"GeoJSON disponible : {geojson}")
