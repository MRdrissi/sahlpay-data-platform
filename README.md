# SahlPay Data Platform

Preuve de concept d'analyse de paiements mobiles et de détection de signaux de fraude avec Kafka, Spark, MinIO, Delta Lake, GraphX et GraphFrames.

Projet **Écosystème Big Data 2**, 5ème année EMSI, 2026–2027. Équipe : Marwane, Mouad, Zakaria.

## Contexte et architecture cible

SahlPay.ma est un portefeuille mobile fictif : paiements commerçants **P2M** et transferts **P2P**. Le système métier envisagé (API Spring Boot + PostgreSQL) émet les états `INITIATED`, `AUTHORIZED`, `COMPLETED`, `REJECTED`, `REVERSED` ; ce dépôt fournit un simulateur. La plateforme analytique complète PostgreSQL sans le remplacer et repère des structures inhabituelles sans conclure automatiquement à la fraude.

Le projet couvre l'ingestion d'événements, les traitements batch et streaming, le stockage en couches Bronze/Silver/Gold et l'analyse de graphes. Un tableau de bord de conformité complète le périmètre en bonus.

```mermaid
flowchart LR
    P[Producteur simulé] -->|topic transactions : 3 partitions| K[(Kafka KRaft)]
    P -->|JSONL batch| B[Bronze]
    K --> S[Spark Structured Streaming]
    S --> B
    B --> SI[Silver : Parquet nettoyé et enrichi]
    M[merchants.json] -.-> SI
    SI --> G[Gold : KPI Delta Lake]
    SI --> GR[GraphX / GraphFrames]
    GR --> GA[Gold : graph_analysis]
    G --> D[Dashboard conformité]
    GA --> D
```

Organisation cible du bucket `lake` :

```text
lake/
├── bronze/
│   ├── history/                # transactions_history.jsonl, EPIC-02
│   └── transactions_raw/       # JSON Kafka bruts, EPIC-04
├── silver/
│   ├── transactions_history/   # Parquet partitionné par city, EPIC-03
│   └── transactions_clean/     # Parquet par city et date, EPIC-05
├── gold/
│   ├── kpi_city_10min/         # Delta, fenêtres tumbling, EPIC-05
│   └── graph_analysis/         # Parquet par type d'anomalie, EPIC-06
├── checkpoints/                # Structured Streaming
└── _tests/                     # données de validation technique
```

## Démarrage

Git, Docker Desktop/Compose v2 avec conteneurs Linux (WSL 2 sous Windows), 16 Go de RAM recommandés. PowerShell :

```powershell
git clone https://github.com/MRdrissi/sahlpay-data-platform.git
cd sahlpay-data-platform
if (!(Test-Path .env)) { Copy-Item .env.example .env }
# Renseigner MINIO_ROOT_USER, MINIO_ROOT_PASSWORD et POSTGRES_PASSWORD dans .env.
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

Le [guide d'infrastructure](docs/epics/epic-01/us-01-infrastructure.md) détaille les ports, volumes, contrôles et dépannages. Initialiser le [topic Kafka et le bucket MinIO](docs/epics/epic-01/us-05-cluster-validation.md#utilisation), puis consulter le [guide du producteur](producer/README.md) et les [documentations des traitements](docs/epics) selon le besoin.

| Service | Accès local |
|---|---|
| Spark Master / Workers | http://localhost:8080 / http://localhost:8081 / http://localhost:8082 |
| Spark Application UI | http://localhost:4040 pendant une session |
| MinIO API / Console | http://localhost:9000 / http://localhost:9001 |
| JupyterLab | http://localhost:8888 ; jeton : `docker compose logs jupyter` |
| Kafka | `localhost:29092` depuis l'hôte ; `kafka:9092` depuis les conteneurs |
| Backend API / Swagger UI | http://localhost:8000 / http://localhost:8000/docs |
| PostgreSQL (backend) | `localhost:55432` depuis l'hôte ; `postgres:5432` depuis les conteneurs |
| Dashboard Streamlit | http://localhost:8501 |

Arrêt : `docker compose down` conserve les volumes ; `docker compose down -v` supprime aussi données Kafka/MinIO et cache Ivy. L'environnement local ne fournit ni haute disponibilité ni sauvegarde externe.

## Stack et organisation du dépôt

Kafka assure l'ingestion, Spark les traitements distribués, MinIO le stockage objet et Delta Lake les tables transactionnelles. GraphX et GraphFrames servent aux analyses de graphes ; JupyterLab permet l'exploration et la validation.

Les versions et ressources sont définies dans [Docker Compose](docker-compose.yaml), le [Dockerfile Jupyter](infrastructure/jupyter/Dockerfile) et la [configuration Spark](infrastructure/spark/spark-defaults.conf). Les [règles de compatibilité](docs/epics/epic-01/us-03-dependencies.md#livrables) accompagnent ces configurations.

```text
sahlpay-data-platform/
├── docker-compose.yaml
├── .env.example
├── infrastructure/            # Dockerfile Jupyter, spark-defaults.conf
├── producer/                  # CLI, domaine, génération, adaptateurs, tests
├── spark/
│   ├── batch/                 # RDD, DataFrames et Spark SQL
│   └── streaming/             # traitements en continu
├── graph/                     # analyses GraphX et GraphFrames
├── notebooks/                 # exploration et validations techniques
├── data/                      # JSONL et merchants.json générés, non versionnés
├── docs/
│   ├── conventions/           # documentation et collaboration Git
│   ├── epics/                 # bilans des epics et guides des User Stories
│   └── screenshots/           # preuves classées par epic et User Story
├── services/                  # backend FastAPI, contrats et tableau de bord (EPIC-07)
├── .gitattributes
├── .gitignore
└── README.md
```

[US-04](docs/epics/epic-01/us-04-repository.md) détaille les conventions, exclusions Git et montages/copies nécessaires.

## Documentation

- Les [documentations des epics](docs/epics) regroupent les réalisations, livrables, procédures et résultats de validation. Chaque dossier contient un README de synthèse et les guides des User Stories ; les [captures](docs/screenshots) sont classées par epic et US.

- [Améliorations du projet](docs/improvements.md)

## Organisation du travail

Les règles communes sont décrites dans les [conventions de documentation](docs/conventions/docu.md) et les [conventions Git](docs/conventions/git.md).

`main` contient les jalons livrés. Chaque epic se développe sur une branche `epic/xx-yyyy`, puis rejoint `develop` après validation collective. Chaque subtask fait l'objet d'un commit `feat(st-xx-yy): zzzz`, publié dès sa validation ; la documentation de l'US est rédigée à sa clôture.
