# US-01 — Infrastructure Docker

## Objectif

Fournir Kafka, MinIO et un cluster Spark Standalone accessible depuis Jupyter pour les traitements batch et streaming.

## Livrables

- [docker-compose.yaml](../../../docker-compose.yaml) : six services sur le réseau bridge `sahlpay-network` (nom Docker : `sahlpay-data-platform_sahlpay-network`).
- [Dockerfile Jupyter](../../../infrastructure/jupyter/Dockerfile) : même image Spark que le Master et les Workers, utilisateur `spark`, JupyterLab 4.4.10.
- [.env.example](../../../.env.example) : `MINIO_ROOT_USER` et `MINIO_ROOT_PASSWORD`, à renseigner dans `.env` non versionné.
- [Notebook du premier calcul et du test TCP](../../../notebooks/01_spark_cluster_test.ipynb).

| Service | Configuration | Accès depuis l'hôte / les conteneurs |
|---|---|---|
| Kafka | `apache/kafka:3.9.1`, broker/controller KRaft unique, réplication 1 | `localhost:29092` / `kafka:9092` ; controller `9093` interne |
| Spark Master | `ghcr.io/apache/spark-docker/spark:3.5.7-scala2.12-java17-python3-ubuntu` | UI http://localhost:8080 ; `spark://spark-master:7077` interne |
| Workers 1 et 2 | Même image ; chacun 2 cœurs et 2 GiB | UI http://localhost:8081 et http://localhost:8082 (port interne `8081`) |
| MinIO | `ghcr.io/coollabsio/minio:RELEASE.2025-10-15T17-29-55Z` | API http://localhost:9000 / `http://minio:9000` ; console http://localhost:9001 |
| Jupyter | Image locale `sahlpay-jupyter:spark-3.5.7` | http://localhost:8888 ; Spark UI http://localhost:4040 pendant la session |

Les interfaces Spark/Jupyter sont publiées sur `127.0.0.1`. Dans un conteneur, `localhost` désigne ce conteneur : utiliser les noms des services pour joindre ses voisins.

| Persistance | Montage |
|---|---|
| `kafka_data` | `/var/lib/kafka/data`, également défini par `KAFKA_LOG_DIRS` |
| `minio_data` | `/data` |
| `ivy_cache` | `/home/spark/.ivy2` dans Jupyter |
| Notebooks locaux | `./notebooks` → `/home/spark/notebooks` |
| Configuration Spark | `./infrastructure/spark/spark-defaults.conf` → `/opt/spark/conf/spark-defaults.conf`, lecture seule |

## Utilisation

Prérequis : Git, Docker Desktop avec conteneurs Linux (WSL 2 sous Windows), Compose v2, accès Internet au premier téléchargement ; 16 Go de RAM recommandés. Commandes PowerShell à la racine du dépôt.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
# Renseigner les identifiants MinIO dans .env avant le démarrage.
docker ps
docker compose config --quiet
docker compose up -d --build
docker compose ps
docker compose logs --tail 50 kafka spark-master spark-worker-1 spark-worker-2 jupyter
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose exec kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka:9092 describe --status
```

Libérer les ports `4040`, `8080`, `8081`, `8082`, `8888`, `9000`, `9001`, `29092` en cas de conflit. Le jeton Jupyter est disponible avec `docker compose logs jupyter`. Initialiser ensuite le topic et le bucket avec [US-05](us-05-cluster-validation.md#utilisation).

```powershell
docker compose down     # conserve les volumes
docker compose down -v  # réinitialisation volontaire : supprime données et cache Ivy
```

## Validation

Exécuter le notebook dans Jupyter : `spark.range(0, 1_000_000, numPartitions=8).count()` renvoie **1 000 000** ; les connexions TCP vers `kafka:9092`, `minio:9000` et `spark-master:7077` réussissent. Master UI affiche **2 Workers ALIVE, 4 cœurs et 4 GiB** ; l'application réserve 2 cœurs et 1 GiB par Executor. Le notebook initial a enregistré `defaultParallelism = 2` ; US-05 a ensuite observé 4. Le nombre de partitions ne prouve pas à lui seul l'utilisation des deux Workers.

Preuves : [conteneurs](../../screenshots/epic-01/us-01/01-conteneurs-infrastructure.png), [Master](../../screenshots/epic-01/us-01/02-spark-master-workers.png), [calcul](../../screenshots/epic-01/us-01/04-calcul-distribue.png), [réseau](../../screenshots/epic-01/us-01/03-connectivite-reseau.png).

Le test TCP ne valide pas les échanges Kafka/S3 applicatifs : voir [US-03](us-03-dependencies.md). La validation après clonage sur une seconde machine reste un contrôle complémentaire de reproductibilité.

## Réutilisation

- Le Driver s'exécute dans Jupyter : utiliser `spark.driver.host=jupyter`, `spark.driver.bindAddress=0.0.0.0` et le Master interne. Le modèle complet est dans [US-05](us-05-cluster-validation.md#utilisation).
- Conserver le stockage Kafka dans `/var/lib/kafka/data` : l'ancien montage `/tmp/kraft-combined-logs` provoquait `AccessDeniedException`. Pour réinitialiser **uniquement un volume Kafka jetable**, les commandes historiques sont `docker compose rm -sf kafka`, `docker volume rm sahlpay-data-platform_kafka_data`, puis `docker compose up -d kafka` ; elles effacent ses données.
- L'image MinIO communautaire remplace celle de Quay qui renvoyait `401 UNAUTHORIZED` lors du déploiement initial.
- Limites : une seule machine, pas de haute disponibilité, Kafka en PLAINTEXT, stockage local sans sauvegarde externe, authentification/autorisation interservices incomplète. Ne pas exposer les interfaces techniques à Internet.
