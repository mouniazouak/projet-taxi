# Pipeline géospatial des courses de taxis

Projet du Binôme 1 basé sur les données NYC TLC Yellow Taxi Trip Records.

## Architecture

```text
NYC TLC Parquet -> Python Producer -> Kafka -> Consumer -> MongoDB
                                      |
                                      +-> Spark + Apache Sedona -> PostGIS -> Kepler.gl
```

Le fichier NYC TLC est historique. Kafka permet de simuler un flux temps réel en envoyant les courses progressivement.

La validation Kafka peut utiliser trois topics sans supprimer le topic historique :

```text
taxi-trips-raw -> consumer/kafka_validator.py -> taxi-trips-valid
                                             -> taxi-trips-dlq
```

Pour activer ce mode, envoyez le producteur vers `taxi-trips-raw`, puis lancez le validateur avant le consommateur MongoDB :

```powershell
$env:KAFKA_TOPIC="taxi-trips-raw"
& ".\.venv\Scripts\python.exe" producer\producer.py
& ".\.venv\Scripts\python.exe" consumer\kafka_validator.py
& ".\.venv\Scripts\python.exe" consumer\consumer_mongodb.py
```

Le mode existant avec `taxi-trips-valid` reste disponible.

## Installation

```cmd
python -m venv .venv
.venv\\Scripts\\activate
pip install -r requirements.txt
```

## Services Docker

```cmd
docker run -d --name kafka -p 9092:9092 apache/kafka:4.4.0
docker run -d --name mongodb-taxi -p 27017:27017 mongo:8.0
docker run -d --name postgis-taxi -e POSTGRES_USER=taxi_user -e POSTGRES_PASSWORD=taxi_password -e POSTGRES_DB=taxi_db -p 5433:5432 postgis/postgis:16-3.4
```

## Exécution

```cmd
python producer\\producer.py
python consumer\\consumer.py
python consumer\\consumer_mongodb.py
python processing\\sedona_processing.py
python storage\\load_postgis.py
python storage\\load_mongodb.py
python visualization\\kepler_map.py
```

## Orchestration complète

Pour lancer toute la pipeline localement, après avoir démarré les trois conteneurs Docker :

```powershell
& ".\.venv\Scripts\python.exe" orchestration\run_pipeline.py
```

Le lanceur enchaîne les étapes zones, Sedona, PostGIS, MongoDB, Kafka et Kepler.gl. Il s'arrête dès qu'une étape échoue. Pour vérifier l'ordre sans exécuter les traitements :

```powershell
& ".\.venv\Scripts\python.exe" orchestration\run_pipeline.py --dry-run
```

Le workflow DolphinScheduler prêt à être soumis se trouve dans `orchestration/dolphinscheduler_pipeline.py`. Le Worker doit voir le projet dans `TAXI_PROJECT_DIR` et les services Docker dans son réseau.

## API FastAPI

L'API expose l'état de la pipeline, les manifests de lots, le contrôle des stockages et les fichiers d'analyse :

```powershell
& ".\.venv\Scripts\python.exe" -m uvicorn api.app:app --host 127.0.0.1 --port 8000
```

Puis ouvrez `http://127.0.0.1:8000/docs` pour voir l'interface Swagger.

Endpoints principaux : `/health`, `/pipeline/status`, `/pipeline/batches`, `/quality/storage` et `/analytics/files`.

## Analyses, qualité et dashboard

Les indicateurs historiques sont générés dans `output/analytics` :

```powershell
& ".\.venv\Scripts\python.exe" processing\generate_analytics.py
```

Pour vérifier que PostGIS et MongoDB contiennent le même nombre de courses :

```powershell
& ".\.venv\Scripts\python.exe" quality\verify_storage.py
```

Pour ouvrir le dashboard Streamlit :

```powershell
& ".\.venv\Scripts\python.exe" -m streamlit run dashboard\app.py
```

Puis ouvrez `http://localhost:8501`.

La carte Kepler.gl lit en priorité les trajets Kafka enregistrés dans MongoDB (`taxi_db.taxi_trips`, identifiants `TLC_`). Si MongoDB est indisponible, le script utilise automatiquement `data/processed_trips.parquet` comme solution de secours.

Résultats vérifiés : 10 000 courses traitées, stockage PostGIS et MongoDB chargés, et carte Kepler.gl générée.

La donnée de référence utilisée dans ce projet est `yellow_tripdata_2024-01.parquet` (janvier 2024). La limite d'exécution courante est de 200 000 trajets, configurable avec `MAX_TRIPS`.
