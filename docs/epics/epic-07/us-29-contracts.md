# US-29 — Contrats du backend : modèle métier, API REST et événement Kafka

## 1. Objectif

Fixer, avant toute implémentation, les trois contrats du backend Python
(FastAPI) qui remplace l'architecture Spring Boot initialement prévue :

- le **modèle métier** `Transaction` / `Merchant` et la machine d'états des statuts ;
- l'**API REST**, dont le contrat OpenAPI est généré depuis le code et versionné ;
- l'**événement Kafka** publié à chaque changement de statut, strictement aligné
  sur `TRANSACTION_SCHEMA` ([US-09](../epic-03/us-09-dataframe-loading.md)) pour
  que les pipelines Spark des EPIC-04 et EPIC-05 le consomment sans modification.

```mermaid
flowchart LR
    D[app/domain<br/>Pydantic + transitions] --> A[app/api<br/>routeurs FastAPI]
    A -->|python -m app.export_openapi| O[contracts/openapi.json]
    D -->|model_dump json| E[contracts/transaction-event.schema.json]
    E -->|topic transactions, clé tx_id| P[parse_transactions US-15]
```

## 2. Livrables

| Sous-tâche | Livrable |
|---|---|
| ST-29-01 | [Modèle métier](../../../services/contracts/domain-model.md) (diagramme d'états), [`app/domain/`](../../../services/backend/app/domain) : [`values.py`](../../../services/backend/app/domain/values.py), [`models.py`](../../../services/backend/app/domain/models.py), [`transitions.py`](../../../services/backend/app/domain/transitions.py) |
| ST-29-02 | [Routeurs](../../../services/backend/app/api) (réponse 501), [`schemas.py`](../../../services/backend/app/api/schemas.py), [`export_openapi.py`](../../../services/backend/app/export_openapi.py), [`openapi.json`](../../../services/contracts/openapi.json) |
| ST-29-03 | [`transaction-event.schema.json`](../../../services/contracts/transaction-event.schema.json), [exemples](../../../services/contracts/examples/transaction-events.json), [test Spark](../../../spark/streaming/tests/test_transaction_event_contract.py) |
| ST-29-04 | Présente documentation |

Les fichiers de code ne portent pas le numéro d'US.

### Correspondance avec les schémas Spark

| Contrat backend | Référence Spark | Contrôle |
|---|---|---|
| `Transaction` : 10 champs, même ordre | `TRANSACTION_SCHEMA` | `test_domain_alignment.py` (lecture `ast`, sans pyspark) |
| `Merchant` : 6 champs, même ordre | `MERCHANT_SCHEMA` | idem |
| `TransactionType`, `Channel`, `TransactionStatus`, `City` | `ALLOWED_*` de [`us12_cleaning.py`](../../../spark/batch/us12_cleaning.py) | idem |
| `MerchantCategory`, villes, canaux, statuts | [`producer/config.py`](../../../producer/config.py) | idem |
| Préfixes `W-`, `M-`/`W-` selon le type, `D-` | `filter_business_values` | `test_domain_models.py` |
| `amount_mad` : `Decimal` > 0, 2 décimales, **nombre** JSON | `DecimalType(18, 2)` | `test_event_contract.py` |
| `event_time` : UTC, `YYYY-MM-DDTHH:MM:SSZ` | `TIMESTAMP_FORMAT` | `test_event_contract.py`, test Spark |

### Machine d'états

`INITIATED → AUTHORIZED | REJECTED`, `AUTHORIZED → COMPLETED | REJECTED`,
`COMPLETED → REVERSED` ; `REJECTED` et `REVERSED` sont finaux.
`is_allowed_transition(current, target)` est une fonction pure.

### API REST (v1.0.0)

| Méthode et chemin | Succès | Erreurs |
|---|---|---|
| `POST /transactions` | 201 `Transaction` (`INITIATED`) | 400 règle P2M/P2P, 422 |
| `GET /transactions/{tx_id}` | 200 | 404, 422 |
| `POST /transactions/{tx_id}/status` | 200 | 404, 409 transition interdite, 422 |
| `GET /merchants?limit=50&offset=0` | 200 `MerchantPage` | 422 |
| `GET /merchants/export` | 200 tableau au format `merchants.json` | — |
| `GET /merchants/{merchant_id}` | 200 | 404, 422 |
| `POST /merchants` | 201 | 409 déjà existant, 422 |
| `PUT /merchants/{merchant_id}` | 200 | 404, 422 |

Les erreurs 400, 404 et 409 ont le corps `{"detail": "..."}`.
Toutes les opérations renvoient 501 tant que l'implémentation (US-30, US-31)
n'est pas livrée ; l'implémentation ne doit pas modifier `openapi.json`.

### Événement Kafka

Topic `transactions`, clé `tx_id` (UTF-8), valeur JSON conforme au schéma :
les dix champs de `TRANSACTION_SCHEMA`, aucun champ supplémentaire.
**Un événement par changement de statut** : `(tx_id, status)` est unique,
ce qui correspond à la clé de déduplication Silver
([US-19](../epic-05/us-19-silver-streaming.md)).

### Décisions

- `tx_id` généré par le backend : `TX-` + UUID hexadécimal, pour ne jamais
  entrer en collision avec les identifiants séquentiels du simulateur.
- Le schéma JSON ne contrôle que les **préfixes**, comme Silver : le
  producteur émet aussi `D-FRAUD-SHARED-000` ou `W-88001`.
- `multipleOf: 0.01` n'est pas utilisé : il rejette des montants valides
  (`4999.99`) à cause des flottants binaires. Le modèle Pydantic impose les
  deux décimales.
- Le montant est sérialisé en nombre (Pydantic v2 sérialise un `Decimal` en
  chaîne par défaut).
- `/health` (US-30) est exclu du contrat : c'est un point technique, pas une
  opération métier.
- Le dossier `services/contracts` est monté en lecture seule dans le
  conteneur Jupyter pour les tests Spark.

## 3. Utilisation

Environnement local (Python 3.11), depuis la racine du dépôt :

```powershell
py -3.11 -m venv services\backend\.venv
services\backend\.venv\Scripts\python -m pip install -r services\backend\requirements.txt
```

Régénérer le contrat OpenAPI après une modification de l'API :

```powershell
cd services\backend; .venv\Scripts\python -m app.export_openapi; cd ..\..
```

Rejouer toute la validation des contrats (une commande) :

```powershell
cd services\backend; .venv\Scripts\python -m pytest -v; cd ..\..
```

Parsing des exemples par Spark (infrastructure démarrée) :

```powershell
docker compose exec -T -e PYTHONPATH=/home/spark:/opt/spark/python `
  jupyter /opt/spark/bin/spark-submit --master "local[2]" `
  --conf spark.ui.showConsoleProgress=false --conf spark.log.level=ERROR `
  /home/spark/spark/streaming/tests/test_transaction_event_contract.py
```

## 4. Validation

Exécutions du 19 décembre 2026.

| Suite | Résultat |
|---|---:|
| `test_transitions.py` (25 couples de statuts) | 30/30 |
| `test_domain_models.py` | 37/37 |
| `test_domain_alignment.py` | 7/7 |
| `test_openapi_contract.py` (dérive, OpenAPI 3, codes, exemples) | 4/4 |
| `test_event_contract.py` | 18/18 |
| **pytest backend** | **96/96** |
| `test_transaction_event_contract.py` (Spark, `FAILFAST`) | 4/4 |

| Preuve | Capture |
|---|---|
| Tests pytest des contrats | [01-contract-tests.png](../../screenshots/epic-07/us-29/01-contract-tests.png) |
| Diagramme d'états | [02-state-diagram.png](../../screenshots/epic-07/us-29/02-state-diagram.png) |
| Exemples parsés par Spark sans `null` | [03-spark-event-parsing.png](../../screenshots/epic-07/us-29/03-spark-event-parsing.png) |

Revue croisée du modèle métier : à réaliser par un autre membre du trinôme.

## 5. Réutilisation

- US-30 et US-31 implémentent les routeurs sans modifier `openapi.json` ;
  `test_contract_is_up_to_date` le garantit.
- Le backend publie `Transaction.model_dump(mode="json")` : la sérialisation
  testée ici est celle de l'événement Kafka.
- Toute évolution des règles Spark (`ALLOWED_*`, schémas) fait échouer
  `test_domain_alignment.py` tant que le backend n'est pas aligné.
