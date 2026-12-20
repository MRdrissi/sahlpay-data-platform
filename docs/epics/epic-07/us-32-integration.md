# US-32 — Intégration Docker Compose et flux API → Kafka → Spark → Silver

## 1. Objectif

Ajouter PostgreSQL et le backend ([US-30](us-30-backend-transactions.md),
[US-31](us-31-backend-merchants.md)) à Docker Compose, avec des healthchecks,
puis démontrer de bout en bout qu'une transaction créée par l'API produit
des événements Kafka lus par les traitements Spark existants
([EPIC-04](../epic-04/README.md)) et par la couche Silver
([US-19](../epic-05/us-19-silver-streaming.md)).

```mermaid
flowchart LR
    C[Client REST] -->|POST /transactions<br/>POST /status| B[backend :8000]
    B <--> PG[(postgres :5432)]
    D[./data/merchants.json] -.->|démarrage| B
    B -->|clé tx_id| K[(Kafka transactions)]
    B -->|GET /merchants/export| M[load_merchants]
    K --> R[read_kafka_stream] --> P[parse_transactions FAILFAST]
    P --> S[to_silver US-19] --> SI[(Silver Parquet)]
    M --> S
```

## 2. Livrables

| Sous-tâche | Livrable |
|---|---|
| ST-32-01 | Service `postgres` ([`docker-compose.yaml`](../../../docker-compose.yaml)), variables `POSTGRES_*` dans [`.env.example`](../../../.env.example) |
| ST-32-02 | [Dockerfile](../../../services/backend/Dockerfile), [`.dockerignore`](../../../services/backend/.dockerignore), service `backend` |
| ST-32-03 | [Test de bout en bout](../../../spark/streaming/tests/test_backend_to_spark.py), tests 1 et 2 |
| ST-32-04 | Même fichier, test 3 (Silver et rejeu) |
| ST-32-05 | Présente documentation, [README](../../../README.md) (accès, `.env`) |

### Services ajoutés

| Service | Image | Accès | Healthcheck | Dépendances |
|---|---|---|---|---|
| `postgres` | `postgres:17.6-alpine`, volume `postgres_data` | `127.0.0.1:55432` (hôte), `postgres:5432` | `pg_isready` | — |
| `backend` | `sahlpay-backend:1.0.0` (`python:3.11.11-slim`, Uvicorn, utilisateur non root) | `127.0.0.1:8000` | `GET /health` (PostgreSQL **et** topic Kafka) | `postgres` healthy, `kafka-init` terminé avec succès |

Configuration du backend dans Compose :

| Variable | Valeur |
|---|---|
| `DATABASE_URL` | construite depuis `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` |
| `KAFKA_TOPIC` | `${BACKEND_KAFKA_TOPIC:-transactions}` : surchargé uniquement par le test |
| `MERCHANTS_SOURCE_PATH` | `/data/merchants.json` (`./data` monté en lecture seule) |
| `S3_ENDPOINT_URL`, `MINIO_ROOT_*` | `http://minio:9000`, identifiants MinIO existants |

### Choix techniques

- Le port hôte de PostgreSQL est **55432** : 5432 est souvent occupé par un
  PostgreSQL installé sur le poste.
- `POSTGRES_*` sont obligatoires (`${VAR:?}`) : `docker compose config`
  échoue explicitement si `.env` ne les définit pas ; aucun mot de passe
  n'est versionné.
- Image `slim` sans `curl` : le healthcheck appelle `/health` en Python.
- Le test de bout en bout s'exécute dans le conteneur Jupyter et appelle
  `http://backend:8000` sur le réseau Compose ; il réutilise
  `read_kafka_stream`, `parse_transactions`, `load_merchants`, `to_silver` et
  `start_silver_sink` sans les modifier.
- Isolation : topic `sahlpay-backend-flow-<runId>` et objets
  `s3a://lake/tests/backend/<runId>/` ; le backend est redémarré sur ce topic
  pendant le test.

## 3. Utilisation

Ajouter dans `.env` (valeurs locales) :

```text
POSTGRES_DB=sahlpay
POSTGRES_USER=sahlpay
POSTGRES_PASSWORD=<mot de passe local>
```

Démarrage (le producteur doit avoir généré `data/merchants.json`) :

```powershell
docker compose config --quiet
docker compose up -d --build postgres backend
docker compose ps
curl.exe -s http://localhost:8000/health
docker compose exec -T postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB -c \\dt'
```

Test de bout en bout :

```powershell
# 1. Topic isolé vide
$runId = [guid]::NewGuid().ToString("N")
$topic = "sahlpay-backend-flow-$runId"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
  --create --topic $topic --partitions 1 --replication-factor 1

# 2. Backend sur ce topic
$env:BACKEND_KAFKA_TOPIC = $topic; docker compose up -d backend; Remove-Item Env:BACKEND_KAFKA_TOPIC
Start-Sleep 20; curl.exe -s http://localhost:8000/health

# 3. API -> Kafka -> Spark -> Silver
docker compose exec -T -e PYTHONPATH=/home/spark:/opt/spark/python `
  -e SAHLPAY_RUN_BACKEND_TESTS=1 -e "SAHLPAY_BACKEND_RUN_ID=$runId" `
  jupyter /opt/spark/bin/spark-submit --master "local[2]" `
  --conf spark.ui.showConsoleProgress=false --conf spark.log.level=ERROR `
  /home/spark/spark/streaming/tests/test_backend_to_spark.py

# 4. Retour au topic de production
docker compose up -d backend
```

Avec `docker compose up -d`, la chaîne complète tourne aussi avec le
[Silver streaming](../epic-05/us-19-silver-streaming.md#exécution-réelle) :
les transactions créées par l'API arrivent dans `transactions_clean`.

## 4. Validation

Exécutions du 19 décembre 2026.

| Contrôle | Résultat |
|---|---|
| `docker compose config --quiet` | OK |
| `postgres`, `backend` | `healthy` ; tables `merchants` et `transactions` créées |
| `/health` dans le conteneur | `database: ok`, `kafka: ok` (`postgres:5432`, `kafka:9092`) |
| Chargement au démarrage | `Merchants loaded from /data/merchants.json: 300 in database` |
| `test_1` : API → Kafka → `parse_transactions` | 6 transactions, **15 événements** lus en un micro-batch, statuts et types attendus, aucun `null` |
| `test_2` : export → `load_merchants` | 300 lignes, aucun `null` |
| `test_3` : Silver | 15 lignes, P2M enrichis (`merchant_name`, `merchant_category`), P2P sans enrichissement ; après rejeu d'un événement : toujours 15 lignes, `(tx_id, status)` unique |
| pytest backend (US-29 à US-31) | 160/160 |

| Preuve | Capture |
|---|---|
| Services `healthy` | [01-compose-ps.png](../../screenshots/epic-07/us-32/01-compose-ps.png) |
| `/health` et tables PostgreSQL | [02-health-and-tables.png](../../screenshots/epic-07/us-32/02-health-and-tables.png) |
| Micro-batch Spark des événements de l'API | [03-spark-micro-batch.png](../../screenshots/epic-07/us-32/03-spark-micro-batch.png) |
| Silver et rejeu sans doublon | [04-silver-replay.png](../../screenshots/epic-07/us-32/04-silver-replay.png) |

## 5. Réutilisation

- Le tableau de bord de l'EPIC-07 peut appeler l'API sur `backend:8000` et
  lire les couches Silver et Gold existantes.
- Pour alimenter la plateforme depuis l'API plutôt que depuis le
  simulateur : `docker compose up -d`, lancer le
  [Silver streaming](../epic-05/us-19-silver-streaming.md), puis créer des
  transactions par l'API.
- Limite héritée de l'US-30 : sans table outbox, un arrêt brutal entre le
  commit et la publication peut perdre un événement.
