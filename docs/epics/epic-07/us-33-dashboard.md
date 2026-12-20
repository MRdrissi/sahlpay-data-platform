# US-33 — Dashboard Streamlit : KPI Gold et anomalies de graphe

## 1. Objectif

Offrir une interface web simple qui lit directement le lac de données :

- les **KPI Gold** par ville et les sessions de portefeuilles
  ([US-20](../epic-05/us-20-kpi-windows.md), [US-21](../epic-05/us-21-gold-delta.md)) ;
- les **anomalies de graphe** `graph_analysis` (EPIC-06, US-27/US-28),
  présentées comme des **signaux à investiguer**, jamais comme des preuves ;
- en option, un **simulateur** qui crée des paiements via le backend
  ([US-30](us-30-backend-transactions.md)).

Le dashboard ne passe ni par Spark ni par le backend pour lire les données.

```mermaid
flowchart LR
    G[(MinIO lake/gold<br/>Delta)] -->|deltalake| R[data_access.LakeReader]
    A[(lake/gold/graph_analysis<br/>Parquet par anomaly_type)] -->|pyarrow + s3fs| R
    F[(fixtures/lake<br/>local)] -.->|DASHBOARD_DATA_SOURCE=fixtures| R
    R --> C[store : st.cache_data TTL]
    C --> K[Indicateurs]
    C --> AN[Anomalies]
    S[Simulateur] -->|POST /transactions<br/>POST /status| B[backend :8000] --> KF[(Kafka)]
```

## 2. Livrables

| Sous-tâche | Livrable |
|---|---|
| ST-33-01 | [`contracts.py`](../../../services/dashboard/contracts.py) (schémas pyarrow), [`fixtures/generate.py`](../../../services/dashboard/fixtures/generate.py), [tests de contrat](../../../services/dashboard/tests/test_contracts.py), [tables Gold écrites par Spark](../../../spark/streaming/tests/test_dashboard_delta_compat.py) relues par [deltalake](../../../services/dashboard/tests/test_spark_compat.py) |
| ST-33-02 | [`data_access.py`](../../../services/dashboard/data_access.py), [tests](../../../services/dashboard/tests/test_data_access.py) |
| ST-33-03 | [`app.py`](../../../services/dashboard/app.py), [`store.py`](../../../services/dashboard/store.py), [`ui.py`](../../../services/dashboard/ui.py), [thème](../../../services/dashboard/.streamlit/config.toml), [icônes Lucide](../../../services/dashboard/assets/icons/), [`requirements.txt`](../../../services/dashboard/requirements.txt) |
| ST-33-04 | Pages [Indicateurs](../../../services/dashboard/views/kpi.py), [Anomalies](../../../services/dashboard/views/anomalies.py), [Simulateur](../../../services/dashboard/views/simulator.py) ; [`graph_view.py`](../../../services/dashboard/graph_view.py), [`backend_client.py`](../../../services/dashboard/backend_client.py) ; [tests AppTest](../../../services/dashboard/tests/test_app.py), [tests de rendu](../../../services/dashboard/tests/test_views.py) |
| ST-33-05 | [Dockerfile](../../../services/dashboard/Dockerfile), service `dashboard` dans [`docker-compose.yaml`](../../../docker-compose.yaml), [README](../../../README.md), présente documentation |

### Contrat de données (ST-33-01)

| Table | Format, chemin | Champs (type pyarrow) | Source |
|---|---|---|---|
| `kpi_city_10min` | Delta, `lake/gold/kpi_city_10min/` | `window_start`, `window_end` (timestamp UTC), `city` (string), métriques | `KPI_CITY_TUMBLING_SCHEMA` |
| `kpi_city_sliding` | Delta, `lake/gold/kpi_city_sliding/` | mêmes champs | `KPI_CITY_SLIDING_SCHEMA` |
| `wallet_sessions` | Delta, `lake/gold/wallet_sessions/` | `session_start`, `session_end`, `payer_wallet`, `session_duration_seconds` (int64), métriques | `WALLET_SESSION_SCHEMA` |
| `graph_analysis` | Parquet partitionné `anomaly_type=…`, `lake/gold/graph_analysis/` | `anomaly_type`, `entity_id` (string), `members` (list<string>), `edges` (list<struct src, dst, relation, tx_count, total_mad>), `score` (double), `rule_version` (string), `detected_at` (timestamp UTC) | ST-28-01 (provisoire) |

Métriques communes : `event_count`, `completed_count`, `rejected_count`
(int64), `total_mad` decimal(28,2), `average_mad` decimal(18,2),
`rejection_rate` decimal(5,2) en pourcentage.

Le test compare les schémas Gold du dashboard aux `StructType` de
`us20_kpi_contract.py`, lus par `ast` sans pyspark, et les villes à
`ALLOWED_CITIES`. La conformité porte sur les noms et les types, pas sur
la nullabilité, que Delta et Parquet ne conservent pas toujours.

`graph_analysis` n'existe pas encore : son contrat Spark sera défini par
ST-28-01 (EPIC-06). Les noms de champs et les trois types
(`shared_device`, `transfer_cycle`, `collector`, de `us27_rules.py`)
suivent Jira ; les types de colonnes sont **provisoires** et seront
alignés sur ST-28-01. Une divergence est signalée par l'état d'erreur
« … breaks the contract ».

### graph_analysis simulée, en attendant l'EPIC-06

Pour que le lac soit complet, [`fixtures/simulated_graph.py`](../../../services/dashboard/fixtures/simulated_graph.py)
calcule une `graph_analysis` **simulée** à partir de Silver et la publie
dans `lake/gold/graph_analysis/`. Il applique les trois règles et les
seuils par défaut de `us27_rules.py` (`DEFAULT_RULES`) :

| Type | Règle | Membres | Score |
|---|---|---|---|
| `shared_device` | appareil utilisé par ≥ 3 portefeuilles | portefeuilles | nombre de portefeuilles |
| `collector` | ≥ 3 payeurs distincts, montant moyen ≤ 50 MAD | payeurs | nombre de payeurs |
| `transfer_cycle` | triangle orienté de portefeuilles, ≥ 1 transfert par arête | les 3 portefeuilles | plus petit nombre de transferts d'une arête |

Silver contient une ligne par `(tx_id, status)`, et le producteur
réutilise ses `tx_id` d'un rejeu à l'autre. Une transaction est donc
identifiée par tous ses champs fixes.

Chaque ligne porte `rule_version = simulation-us27-v1` : la page
Anomalies affiche alors le badge « Données simulées ». La publication
**refuse d'écraser** une table qui contient une autre version de règle,
c'est-à-dire la vraie sortie de l'EPIC-06.

```powershell
cd services\dashboard
Get-Content ..\..\.env | Where-Object { $_ -match '^MINIO_ROOT_' } | ForEach-Object {
    $name, $value = $_ -split '=', 2; Set-Item "Env:$name" $value }
.venv\Scripts\python -m fixtures.simulated_graph
```

Sur le Silver actuel, le calcul retrouve exactement les trois scénarios
injectés par `producer/domain/fraud.py` : `D-FRAUD-SHARED-000`
(16 portefeuilles), `W-88999` (40 payeurs), cycle
`W-88101 → W-88102 → W-88103`. C'est aussi la vérité terrain
`GROUND_TRUTH` de l'EPIC-06.

### Paiements d'exemple du simulateur

Toujours en attendant l'intégration complète de l'EPIC-06, chaque
session de la page Simulateur commence par **deux paiements d'exemple**
envoyés au backend ([`EXAMPLES`](../../../services/dashboard/views/simulator.py)) :

| Type | Payeur → bénéficiaire | Montant | Ville · canal | Statut final |
|---|---|---|---|---|
| P2M | `W-10001` → `M-002` | 125,50 MAD | Casablanca · APP | `COMPLETED` (via `AUTHORIZED`) |
| P2P | `W-10002` → `W-10003` | 80,00 MAD | Rabat · USSD | `INITIATED` |

Ils passent par la même API que le formulaire : PostgreSQL, puis Kafka,
puis Silver et Gold. Ils ne sont créés qu'une fois par session et sont
ignorés si le backend refuse ou ne répond pas.

### Lecture bornée (ST-33-02)

- `recent(table, hours)` lit la colonne de temps, prend sa valeur
  maximale, filtre les `hours` heures qui précèdent (filtre poussé dans
  pyarrow), trie du plus récent au plus ancien et coupe à
  `DASHBOARD_MAX_ROWS` (5 000 par défaut).
- `anomalies(type)` trie par score décroissant et coupe au même maximum.
- Table absente ou vide → `DataNotAvailable` (état vide) ; MinIO
  injoignable, journal Delta illisible ou contrat cassé → `LakeError`
  (état d'erreur avec le message).

| Variable | Défaut | Rôle |
|---|---|---|
| `DASHBOARD_DATA_SOURCE` | `fixtures` | `fixtures` ou `minio` |
| `DASHBOARD_LAKE_ROOT` | `fixtures/lake` ou `s3://lake` | racine du lac |
| `S3_ENDPOINT_URL`, `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | `http://localhost:9000` | accès MinIO |
| `DASHBOARD_MAX_ROWS` | `5000` | borne de chaque lecture |
| `DASHBOARD_KPI_HOURS` | `6` | historique initial |
| `DASHBOARD_REFRESH_SECONDS` | `30` | TTL du cache et rafraîchissement |
| `DASHBOARD_BACKEND_URL` | `http://localhost:8000` | API du simulateur |

### Interface (ST-33-03, ST-33-04)

Le style reprend l'application DefectVision (industrial-defect-ai) :
police Outfit, thème clair, titre et accroche, cartes bordées, badges,
accent bleu `#2563eb`. Les icônes sont des SVG de
[Lucide](https://lucide.dev) (paquet `lucide-static` 1.94.0, licence ISC
copiée dans `assets/icons/LICENSE`), intégrées en data URI comme dans
l'application de référence.

Chaque couleur a un sens : bleu = activité et navigation, vert émeraude =
montants, vert = paiements complétés, rouge = rejets et collecteurs,
orange = appareils partagés, violet = cycles de transferts.

| Page | Contenu |
|---|---|
| Indicateurs | Choix fenêtres fixes / glissantes, filtre des villes, historique 1–24 h ; 4 cartes (événements, montant total, montant moyen, taux de rejet) sur la **dernière fenêtre** ; courbe des événements par ville, barres du montant par ville, aire du taux de rejet global ; 3 cartes et tableau des 15 sessions les plus actives |
| Anomalies | Bandeau « Signaux à investiguer » ; une carte par type ; filtre par type ; tableau trié par score ; sous-graphe de la ligne choisie (`st.graphviz_chart`, DOT construit à partir de `members` et `edges`) |
| Simulateur | État du backend ; formulaire P2M (liste des commerçants de l'API) ou P2P ; liste des paiements de la session avec changement de statut ; refus 400/409/422 affichés tels quels |

Les données sont relues toutes les 30 s : `st.cache_data(ttl=30)` et
`st.fragment(run_every=30)` sur les panneaux de la page Indicateurs.

Le sous-graphe affiche au plus 8 nœuds. Les autres sont regroupés dans
un nœud « +N autres », avec une seule arête qui cumule leurs transactions
et montants. Formes : portefeuille = ellipse bleue, appareil = boîte
orange, commerçant = composant vert ; l'entité signalée a un trait épais.

### Service Compose (ST-33-05)

| Service | Image | Accès | Healthcheck | Dépendances |
|---|---|---|---|---|
| `dashboard` | `sahlpay-dashboard:1.0.0` (`python:3.11.11-slim`, utilisateur non root) | `127.0.0.1:8501` | `/_stcore/health` | `minio` démarré |

Dans Compose, la source est `minio` et le simulateur appelle
`http://backend:8000`. Le backend n'est pas une dépendance : sans lui,
seule la page Simulateur affiche « Backend injoignable ».

## 3. Utilisation

### Développement local, sans infrastructure

```powershell
cd services\dashboard
py -3.11 -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
.venv\Scripts\python -m streamlit run app.py
```

Les fixtures (`fixtures/lake/`, non versionnées) sont générées au premier
lancement, ou à la demande avec `.venv\Scripts\python -m fixtures.generate`.

### Avec Docker Compose

```powershell
docker compose up -d --build dashboard
```

Puis ouvrir http://localhost:8501. Pour voir des KPI, alimenter Gold
comme décrit dans [US-21](../epic-05/us-21-gold-delta.md#exécution-réelle).

L'historique est calculé par rapport à la **fenêtre la plus récente** de
la table, et non par rapport à l'heure actuelle : un rejeu daté d'hier
reste visible. Si des événements récents existent (backend, producteur en
mode Kafka), augmenter l'historique pour voir aussi le rejeu.

## 4. Validation

### Tests

```powershell
cd services\dashboard
.venv\Scripts\python -m pytest -v
```

Résultat : **45 passed, 4 skipped**. Les 4 tests ignorés sont ceux de
compatibilité avec Spark, qui demandent l'infrastructure.

Compatibilité deltalake ↔ Spark (Delta 3.3.2), infrastructure démarrée :

```powershell
$run = [guid]::NewGuid().ToString("N").Substring(0, 12)
docker compose exec -T `
    -e PYTHONPATH=/home/spark:/opt/spark/python `
    -e SAHLPAY_DASHBOARD_RUN_ID=$run `
    jupyter /opt/spark/bin/spark-submit --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false --conf spark.log.level=ERROR `
    /home/spark/spark/streaming/tests/test_dashboard_delta_compat.py

cd services\dashboard
Get-Content ..\..\.env | Where-Object { $_ -match '^MINIO_ROOT_' } | ForEach-Object {
    $name, $value = $_ -split '=', 2; Set-Item "Env:$name" $value }
$env:SAHLPAY_RUN_MINIO_TESTS = "1"
$env:SAHLPAY_DASHBOARD_SPARK_ROOT = "s3://lake/tests/dashboard/$run"
.venv\Scripts\python -m pytest -v tests\test_spark_compat.py
```

Résultat : Spark `Ran 1 test … OK`, puis **4 passed**.

| Fichier | Tests | Vérifie |
|---|---:|---|
| `test_contracts.py` | 12 | Schémas Gold = contrat Spark ; chemins ; villes ; fixtures conformes ; 3 types d'anomalies ; détection des écarts |
| `test_data_access.py` | 10 | Fenêtre d'heures, borne `max_rows`, décimaux, tri et filtre des anomalies, états vide et erreur, MinIO injoignable, variables d'environnement |
| `test_views.py` | 6 | DOT (cycle, étoile bornée et fusionnée, formes, échappement), erreurs du backend |
| `test_simulated_graph.py` | 9 | Règles US-27 sur des événements du producteur : les 3 scénarios exacts, membres, scores, seuil de montant ; marquage simulé ; refus d'écraser une table réelle |
| `test_app.py` | 8 | Démarrage en mode fixtures, filtres, états vides et erreur, page Anomalies et sous-graphe, simulateur sans backend |
| `test_spark_compat.py` | 4 | deltalake lit les tables Delta écrites par Spark sur MinIO, valeurs et fuseau exacts |

### Exécution réelle

Lac remis à zéro, puis alimenté avec **une journée continue** de données
simulées (du 18/12 21:00 au 19/12 21:00 UTC) :

1. Suppression de `lake/silver/transactions_clean/`, `lake/gold/*` et des
   quatre checkpoints Silver/Gold.
2. Premier lancement de `run_silver_stream.py` sur un checkpoint vide : il
   enregistre l'offset `latest` du topic sans relire l'historique.
3. `python -m producer --mode file --n 48000 --start-time "2026-12-18T21:00:00Z" --duration-seconds 86400`,
   puis publication dans `transactions`.
4. Silver : 48 000 événements lus en un micro-batch, **47 040** lignes
   écrites (960 doublons du producteur), 0 en retard.
5. Gold (`run_us21_gold.py --available-now`, `local[2]`, driver 1,5 Go) :
   `kpi_city_10min` **1 436** lignes, `kpi_city_sliding` **2 870**,
   `wallet_sessions` **45 611** ; 145 fenêtres de 10 min, sans trou.
6. `python -m fixtures.simulated_graph` : 1 appareil partagé
   (`D-FRAUD-SHARED-000`, 16 portefeuilles), 1 collecteur (`W-88999`,
   40 payeurs), 3 cycles : le cycle injecté `W-88101` (80 transferts par
   arête) et 2 triangles naturels à 1 transfert, faux positifs attendus au
   seuil par défaut (voir `us27_rules.py`).

Dashboard dans Compose (`healthy`), source « MinIO (s3://lake) » : KPI
continus sur 24 h, avec des pics correspondant aux rafales de fraude
injectées ; page Anomalies avec les trois types et le badge « Données
simulées ». Simulateur : paiement créé (`INITIATED`), passé à
`AUTHORIZED`, puis `REVERSED` refusé par le backend (409) et affiché.

Avec 2 Go pour le driver et les autres conteneurs du poste, Docker
Desktop a manqué de mémoire pendant le calcul de Gold. Avec 1,5 Go et
`local[2]`, le calcul passe.

### Captures

| Capture | Contenu |
|---|---|
| ![](../../screenshots/epic-07/us-33/01-tests.png) | `pytest -v` : 45 passed, 4 skipped |
| ![](../../screenshots/epic-07/us-33/02-spark-compat.png) | Tables écrites par Spark puis 4 passed avec deltalake |
| ![](../../screenshots/epic-07/us-33/03-compose-dashboard.png) | `docker compose ps dashboard` healthy |
| ![](../../screenshots/epic-07/us-33/04-kpi-minio.png) | Page Indicateurs, source MinIO, KPI réels |
| ![](../../screenshots/epic-07/us-33/05-kpi-sessions.png) | Sessions de portefeuilles |
| ![](../../screenshots/epic-07/us-33/06-anomalies-minio.png) | Page Anomalies (MinIO) : badge « Données simulées », cartes, tableau |
| ![](../../screenshots/epic-07/us-33/07-anomaly-collector.png) | Sous-graphe d'un collecteur avec « +N autres » |
| ![](../../screenshots/epic-07/us-33/08-simulator.png) | Simulateur : paiement créé et transition refusée (409) |

## 5. Réutilisation

- Contrats Gold : `spark/streaming/us20_kpi_contract.py`, chemins de
  `spark/streaming/us21_gold_delta.py`, villes de `spark/batch/us12_cleaning.py`
  (lus par les tests, non modifiés).
- Types d'anomalies : `graph/graphframes/us27_rules.py` (EPIC-06) ;
  scénarios des fixtures : `producer/domain/fraud.py`.
- API REST : contrat `services/contracts/openapi.json` (US-29), backend
  US-30/US-31 inchangé.
- Pipeline Gold et procédure de rejeu : [US-21](../epic-05/us-21-gold-delta.md).
- Design : application DefectVision (industrial-defect-ai).

**Reste à faire (dépend de l'EPIC-06)** : quand ST-28-01 publiera le
contrat `graph_analysis`, aligner `GRAPH_ANALYSIS_SCHEMA`, laisser le job
de l'EPIC-06 remplacer la table simulée, puis supprimer
`fixtures/simulated_graph.py`.
