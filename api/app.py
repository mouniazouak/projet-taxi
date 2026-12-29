"""API FastAPI pour exposer l'état et les résultats de la pipeline."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException


ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "output"
BATCHES = OUTPUT / "batches"
QUALITY = OUTPUT / "quality" / "storage_verification.json"

app = FastAPI(
    title="NYC Taxi Geospatial Pipeline API",
    version="1.0.0",
    description="Suivi des lots, de la qualité et des résultats de la pipeline taxi.",
)


def read_json(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise HTTPException(status_code=404, detail=f"Fichier absent : {path.name}")
    return json.loads(path.read_text(encoding="utf-8"))


@app.get("/", tags=["système"])
def root() -> dict[str, str]:
    return {"service": "NYC Taxi Geospatial Pipeline API", "status": "ok"}


@app.get("/health", tags=["système"])
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/pipeline/status", tags=["pipeline"])
def pipeline_status() -> dict[str, Any]:
    manifests = sorted(BATCHES.glob("*_manifest.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    latest = read_json(manifests[0]) if manifests else None
    quality = read_json(QUALITY) if QUALITY.exists() else None
    return {
        "dataset": "NYC TLC Yellow Taxi - janvier 2024",
        "latest_manifest": latest,
        "storage_verification": quality,
    }


@app.get("/pipeline/batches", tags=["pipeline"])
def pipeline_batches() -> list[dict[str, Any]]:
    return [read_json(path) for path in sorted(BATCHES.glob("*_manifest.json"), reverse=True)]


@app.get("/quality/storage", tags=["qualité"])
def storage_quality() -> dict[str, Any]:
    return read_json(QUALITY)


@app.get("/analytics/files", tags=["analytics"])
def analytics_files() -> dict[str, list[str]]:
    analytics = OUTPUT / "analytics"
    return {"files": sorted(path.name for path in analytics.iterdir()) if analytics.exists() else []}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("api.app:app", host="127.0.0.1", port=8000, reload=False)
