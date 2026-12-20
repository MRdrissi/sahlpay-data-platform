# US-31 — Backend : API commerçants et export de merchants.json

## 1. Objectif

Ajouter au backend de l'[US-30](us-30-backend-transactions.md) le module
`merchants` : référentiel des 300 commerçants dans PostgreSQL, API REST
définie par l'[US-29](us-29-contracts.md) et export au format exact de
`merchants.json` (`MERCHANT_SCHEMA`), lisible par `load_merchants`
([US-09](../epic-03/us-09-dataframe-loading.md)).

```mermaid
flowchart LR
    F[data/merchants.json<br/>producteur] -->|chargement idempotent| DB[(PostgreSQL merchants)]
    API[API /merchants] <--> DB
    DB -->|GET /merchants/export<br/>merchants_cli export| E[merchants.json]
    E -->|boto3| M[(MinIO s3://lake/...)]
    M -->|load_merchants FAILFAST| S[Spark]
```

## 2. Livrables

| Sous-tâche | Livrable |
|---|---|
| ST-31-01 | Table `merchants` ([`orm.py`](../../../services/backend/app/orm.py)), `load_merchants_file` ([service](../../../services/backend/app/services/merchants.py)), chargement au démarrage ([`main.py`](../../../services/backend/app/main.py)) et commande `load` ([`merchants_cli.py`](../../../services/backend/app/merchants_cli.py)) |
| ST-31-02 | [Routeur](../../../services/backend/app/api/merchants.py) et [service](../../../services/backend/app/services/merchants.py) : liste paginée, détail, création, mise à jour |
| ST-31-03 | `GET /merchants/export`, commande `export` (fichier ou MinIO), [test PySpark](../../../spark/batch/tests/test_merchants_export.py) |
| ST-31-04 | Présente documentation |

Tests backend : [`test_merchants.py`](../../../services/backend/tests/test_merchants.py).

### Choix techniques

- **Chargement idempotent** : `session.merge` par `merchant_id` (insertion
  ou mise à jour), puis comptage. Chaque entrée est validée par le modèle
  `Merchant` ; un fichier invalide est refusé.
- **Deux déclencheurs**, même fonction : au démarrage si
  `MERCHANTS_SOURCE_PATH` est défini (fichier absent : avertissement, pas
  d'échec), ou commande `python -m app.merchants_cli load`.
- **Pagination** `limit` (1 à 500, défaut 50) / `offset`, tri par
  `merchant_id`, réponse `{items, total, limit, offset}`.
- **Mise à jour** complète (`PUT`) ; `merchant_id` ne change pas.
- **Export** : tableau JSON multiligne indenté comme le fichier du
  producteur, champs dans l'ordre de `MERCHANT_SCHEMA`, tri par
  `merchant_id`. Destination configurable : fichier local ou
  `s3://bucket/key` (MinIO via `boto3`, identifiants `MINIO_ROOT_USER` /
  `MINIO_ROOT_PASSWORD`, point d'accès `S3_ENDPOINT_URL`).
- Le référentiel de test est généré par `create_merchants(seed=42)` du
  producteur : 300 commerçants, sans fichier versionné.

## 3. Utilisation

Prérequis : environnement et PostgreSQL de l'[US-30](us-30-backend-transactions.md#3-utilisation),
`data/merchants.json` généré par le [producteur](../../../producer/README.md).

```powershell
cd services\backend
$env:DATABASE_URL = "postgresql+psycopg://sahlpay:devpassword@localhost:55432/sahlpay"
# Chargement (deux fois : toujours 300)
.venv\Scripts\python -m app.merchants_cli load --source ..\..\data\merchants.json
.venv\Scripts\python -m app.merchants_cli load --source ..\..\data\merchants.json
# Ou au démarrage de l'API
$env:MERCHANTS_SOURCE_PATH = "..\..\data\merchants.json"
.venv\Scripts\python -m uvicorn app.main:app --port 8000
```

Exemples :

```powershell
curl.exe -s "http://localhost:8000/merchants?limit=2&offset=0"
curl.exe -s http://localhost:8000/merchants/M-001
curl.exe -s -X POST http://localhost:8000/merchants -H "Content-Type: application/json" `
  -d '{\"merchant_id\":\"M-301\",\"name\":\"Pharmacie Atlas\",\"city\":\"Agadir\",\"category\":\"pharmacie\",\"latitude\":30.42,\"longitude\":-9.59}'
curl.exe -s -X PUT http://localhost:8000/merchants/M-301 -H "Content-Type: application/json" `
  -d '{\"name\":\"Pharmacie Atlas\",\"city\":\"Agadir\",\"category\":\"pharmacie\",\"latitude\":30.43,\"longitude\":-9.6}'
curl.exe -s http://localhost:8000/merchants/export -o merchants_export.json
```

Export vers MinIO puis contrôle Spark (chemin de test isolé) :

```powershell
Get-Content ..\..\.env | ForEach-Object { if ($_ -match '^(MINIO_ROOT_\w+)=(.*)$') { Set-Item "Env:$($Matches[1])" $Matches[2] } }
$runId = [guid]::NewGuid().ToString("N")
.venv\Scripts\python -m app.merchants_cli export --destination "s3://lake/tests/merchants/$runId/merchants.json"
cd ..\..
docker compose exec -T -e PYTHONPATH=/home/spark:/opt/spark/python `
  -e "SAHLPAY_MERCHANTS_EXPORT_PATH=s3a://lake/tests/merchants/$runId/merchants.json" `
  jupyter /opt/spark/bin/spark-submit --master "local[2]" `
  --conf spark.ui.showConsoleProgress=false --conf spark.log.level=ERROR `
  /home/spark/spark/batch/tests/test_merchants_export.py
```

Publication du référentiel de production :
`--destination s3://lake/bronze/reference/merchants.json`.

## 4. Validation

Exécutions du 19 décembre 2026.

| Suite | Résultat |
|---|---:|
| `test_merchants.py` : chargements, API, 404/409/422, export, envoi | 23/23 |
| **pytest backend** (US-29 à US-31) | **160/160** (+1 opt-in) |
| `test_merchants_export.py` (PySpark, `FAILFAST`) | 3/3 |

Résultats de référence :

- Deux chargements successifs dans PostgreSQL : 300 puis 300 commerçants.
- Export envoyé dans `s3://lake/tests/merchants/<runId>/merchants.json` :
  `load_merchants` lit 300 lignes, schéma égal à `MERCHANT_SCHEMA`,
  300 identifiants distincts, aucun `null`.
- `openapi.json` régénéré identique à celui de l'US-29.

| Preuve | Capture |
|---|---|
| Deux chargements : 300 commerçants | [01-idempotent-load.png](../../screenshots/epic-07/us-31/01-idempotent-load.png) |
| API commerçants dans Swagger UI | [02-merchants-api.png](../../screenshots/epic-07/us-31/02-merchants-api.png) |
| Export lu par `load_merchants` (300, sans `null`) | [03-spark-load-merchants.png](../../screenshots/epic-07/us-31/03-spark-load-merchants.png) |

## 5. Réutilisation

- L'US-32 monte `data/` dans le conteneur et définit
  `MERCHANTS_SOURCE_PATH` : le référentiel est chargé au démarrage.
- `GET /merchants/export` fournit à Spark un référentiel identique à celui du
  backend, pour l'enrichissement Silver ([US-19](../epic-05/us-19-silver-streaming.md)).
