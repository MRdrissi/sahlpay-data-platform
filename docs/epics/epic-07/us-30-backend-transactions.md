# US-30 — Backend FastAPI : API transactions, PostgreSQL et publication Kafka

## 1. Objectif

Implémenter le backend Python unique (`services/backend/` : FastAPI,
SQLAlchemy 2, PostgreSQL) qui expose l'API transactions définie par
l'[US-29](us-29-contracts.md) et publie, **après le commit en base**, un
événement Kafka conforme au contrat à chaque changement de statut. Il
remplace l'architecture microservices Spring Boot initialement prévue.

```mermaid
sequenceDiagram
    participant C as Client REST
    participant A as FastAPI
    participant DB as PostgreSQL
    participant K as Kafka transactions
    C->>A: POST /transactions
    A->>A: Transaction (Pydantic, règles US-29)
    A->>DB: INSERT + COMMIT
    A->>K: send(key=tx_id, value=JSON) + get + flush
    A-->>C: 201 Transaction
    C->>A: POST /transactions/{tx_id}/status
    A->>DB: SELECT ... FOR UPDATE
    A->>A: is_allowed_transition ? sinon 409
    A->>DB: UPDATE + COMMIT
    A->>K: un événement (tx_id, nouveau statut)
    A-->>C: 200 Transaction
```

## 2. Livrables

| Sous-tâche | Livrable |
|---|---|
| ST-30-01 | [`requirements.txt`](../../../services/backend/requirements.txt), [`config.py`](../../../services/backend/app/config.py), [`db.py`](../../../services/backend/app/db.py), table `transactions` ([`orm.py`](../../../services/backend/app/orm.py)), [`/health`](../../../services/backend/app/api/health.py), [`main.py`](../../../services/backend/app/main.py) |
| ST-30-02 | [Service transactions](../../../services/backend/app/services/transactions.py), [routeur](../../../services/backend/app/api/transactions.py), [erreurs](../../../services/backend/app/services/errors.py), [tests API](../../../services/backend/tests/test_transactions_api.py) |
| ST-30-03 | [`events.py`](../../../services/backend/app/events.py), [tests de service](../../../services/backend/tests/test_transactions_service.py), [test Kafka réel](../../../services/backend/tests/test_kafka_publication.py) |
| ST-30-04 | Présente documentation |

### Organisation du code

| Module | Rôle |
|---|---|
| `app/domain/` | Modèles et machine d'états (US-29), sans dépendance technique |
| `app/api/` | Routeurs, schémas de requête, dépendances (`get_session`, `get_publisher`) |
| `app/services/` | Cas d'usage : base, machine d'états, publication ; exceptions → 400/404/409 |
| `app/orm.py` | Table `transactions` : état courant d'une transaction |
| `app/events.py` | `KafkaEventPublisher` : même client et réglages que le producteur (`kafka-python`, `acks=all`, clé `tx_id`) |
| `app/config.py` | `DATABASE_URL` (obligatoire), `KAFKA_BOOTSTRAP_SERVERS` (`localhost:29092`), `KAFKA_TOPIC` (`transactions`) |

### Choix techniques

- **Configuration** par variables d'environnement (`pydantic-settings`) :
  aucune valeur secrète par défaut, aucun secret versionné.
- **Schéma** créé au démarrage par `create_all` ; pas d'outil de migration
  (POC).
- **Une ligne par transaction** dans PostgreSQL (état courant) ; l'historique
  des états est porté par les événements Kafka puis par Silver.
- **Concurrence** : `SELECT … FOR UPDATE` sur la transaction modifiée.
- **Publication synchrone** après le commit : `send`, `get` (accusé de
  réception), `flush`. Si le commit échoue, rien n'est publié.
- **Limite acceptée** (pas de table outbox, choix de simplicité) : un arrêt
  brutal entre le commit et la publication perd l'événement ; une panne de
  Kafka renvoie une erreur 500 alors que la transaction est enregistrée.
  PostgreSQL reste la référence.
- Le client Kafka est créé au premier usage : l'API démarre sans Kafka,
  `/health` le signale.
- `/health` renvoie 200 si PostgreSQL répond à `SELECT 1` **et** si le topic
  configuré est joignable ; sinon 503 avec l'état de chaque dépendance.
- Les tests utilisent SQLite en mémoire et un publisher qui enregistre les
  événements ; le test Kafka réel est désactivé par défaut.

## 3. Utilisation

Installation (Python 3.11), depuis la racine du dépôt :

```powershell
py -3.11 -m venv services\backend\.venv
services\backend\.venv\Scripts\python -m pip install -r services\backend\requirements.txt
```

PostgreSQL de développement (conteneur temporaire, mot de passe local) :

```powershell
docker run -d --rm --name sahlpay-postgres-dev `
  -e POSTGRES_DB=sahlpay -e POSTGRES_USER=sahlpay -e POSTGRES_PASSWORD=devpassword `
  -p 127.0.0.1:55432:5432 postgres:17.6-alpine
```

Lancement local (Kafka de Docker Compose sur `localhost:29092`) :

```powershell
cd services\backend
$env:DATABASE_URL = "postgresql+psycopg://sahlpay:devpassword@localhost:55432/sahlpay"
.venv\Scripts\python -m uvicorn app.main:app --port 8000
```

Swagger UI : http://localhost:8000/docs. Exemples :

```powershell
curl.exe -s http://localhost:8000/health
curl.exe -s -X POST http://localhost:8000/transactions -H "Content-Type: application/json" `
  -d '{\"type\":\"P2M\",\"payer_wallet\":\"W-10001\",\"payee_id\":\"M-001\",\"device_id\":\"D-10001\",\"city\":\"Rabat\",\"channel\":\"APP\",\"amount_mad\":125.5}'
curl.exe -s -X POST http://localhost:8000/transactions/<tx_id>/status -H "Content-Type: application/json" `
  -d '{\"status\":\"AUTHORIZED\"}'
curl.exe -s http://localhost:8000/transactions/<tx_id>
```

Tests (Kafka réel sur un topic isolé `sahlpay-backend-test-<uuid>`, conservé) :

```powershell
cd services\backend
.venv\Scripts\python -m pytest -v
$env:SAHLPAY_RUN_KAFKA_TESTS = "1"; .venv\Scripts\python -m pytest -v -s tests\test_kafka_publication.py; Remove-Item Env:SAHLPAY_RUN_KAFKA_TESTS
```

## 4. Validation

Exécutions du 19 décembre 2026.

| Suite | Résultat |
|---|---:|
| Contrats US-29 (domaine, alignement, OpenAPI, événement) | 96/96 |
| `test_transactions_api.py` : 25 couples de statuts par l'API, 400, 404, 422, `/health` | 38/38 |
| `test_transactions_service.py` : rien publié si le commit échoue, clé/valeur/flush | 3/3 |
| **pytest backend** | **137/137** (+1 opt-in) |
| `test_kafka_publication.py` (Kafka réel, `jsonschema`) | 1/1 |

Résultats de référence :

- `openapi.json` régénéré identique à celui de l'US-29.
- Topic isolé : exactement 3 événements `INITIATED`, `AUTHORIZED`,
  `COMPLETED` pour la même clé ; la transition interdite (409) et la création
  invalide (400) n'en publient aucun.
- Contre PostgreSQL 17.6 : `/health` 200 (`database: ok`, `kafka: ok`),
  ligne visible dans `transactions` avec `amount_mad = 125.50`.

| Preuve | Capture |
|---|---|
| Swagger UI | [01-swagger-ui.png](../../screenshots/epic-07/us-30/01-swagger-ui.png) |
| Création, transition et 409 (`curl`) | [02-curl-transactions.png](../../screenshots/epic-07/us-30/02-curl-transactions.png) |
| Tests au vert, dont Kafka réel | [03-tests.png](../../screenshots/epic-07/us-30/03-tests.png) |

## 5. Réutilisation

- L'US-31 ajoute la table `merchants` et son service sur les mêmes `db.py`,
  `deps.py` et gestion d'erreurs.
- L'US-32 conteneurise ce backend : `DATABASE_URL`, `KAFKA_BOOTSTRAP_SERVERS`
  (`kafka:9092`) et `KAFKA_TOPIC` suffisent ; `/health` sert de healthcheck.
- `create_app(settings, publisher)` permet d'injecter une configuration et
  un publisher de test.
