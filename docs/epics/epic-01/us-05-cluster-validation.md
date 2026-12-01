# US-05 — Validation du cluster

## Objectif

Préparer le topic `transactions`, le bucket `lake` et prouver l'exécution Spark sur les deux Workers.

## Livrables

- Kafka : **3 partitions**, facteur de réplication **1** (un seul broker).
- MinIO : bucket `lake`, persistant dans `minio_data`.
- [Notebook de validation](../../../notebooks/02_us05_validation_cluster.ipynb) : session, somme des carrés et noms des Workers.

## Utilisation

Après [US-01](us-01-infrastructure.md#utilisation), depuis PowerShell à la racine :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
  --create --if-not-exists --topic transactions --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
  --describe --topic transactions
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"'
docker compose exec minio mc mb --ignore-existing local/lake
docker compose exec minio mc ls local
```

`--if-not-exists` ne corrige pas un topic existant. S'il possède **moins de 3 partitions**, l'augmenter puis refaire `--describe` :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
  --alter --topic transactions --partitions 3
```

Un topic à plus de 3 partitions ne peut pas être réduit par cette commande. L'alias `local` de `mc` est stocké dans `/tmp/.mc/` : le redéclarer après recréation du conteneur MinIO ; le bucket persiste. Les guillemets simples laissent le shell du conteneur lire les identifiants de son environnement.

Ouvrir le notebook dans Jupyter et exécuter les cellules dans l'ordre. Modèle de session réutilisable :

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("SahlPay-US05-Validation-Cluster")
    .master("spark://spark-master:7077")
    .config("spark.driver.host", "jupyter")
    .config("spark.driver.bindAddress", "0.0.0.0")
    .config("spark.executor.cores", "2")
    .config("spark.executor.memory", "1g")
    .config("spark.cores.max", "4")
    .getOrCreate()
)
sc = spark.sparkContext
```

## Validation

| Contrôle | Référence enregistrée |
|---|---|
| Kafka `--describe` | `PartitionCount: 3`, `ReplicationFactor: 1`, partitions 0–2, leader/réplique/ISR = 1 |
| MinIO `mc ls local` | `lake/` visible |
| Session | Spark 3.5.7, Master `spark://spark-master:7077`, `defaultParallelism = 4` |
| Somme des carrés de 1 à 1 000 000 | 4 partitions ; **333 333 833 333 500 000**, égal à `n*(n+1)*(2*n+1)//6` ; 1,26 s observée |
| Noms renvoyés par les tâches | `spark-worker-1` et `spark-worker-2` |
| Master UI avant `spark.stop()` | 2 Workers ALIVE, application RUNNING, 4 cœurs utilisés, un Executor de 1 GiB par Worker |

Preuves : [topic](../../screenshots/epic-01/us-05/01-topic-transactions.png), [bucket en CLI](../../screenshots/epic-01/us-05/02-creation-bucket-lake.png), [console MinIO](../../screenshots/epic-01/us-05/03-console-bucket-lake.png), [session](../../screenshots/epic-01/us-05/04-session-spark.png), [calcul](../../screenshots/epic-01/us-05/05-calcul-distribue.png), [Master UI](../../screenshots/epic-01/us-05/06-application-workers.png).

## Réutilisation

Les durées et identifiants d'application varient. Terminer chaque notebook avec `spark.stop()` : une session peut réserver les quatre cœurs et bloquer la suivante. Ajouter les [identifiants S3A d'US-03](us-03-dependencies.md#utilisation) pour accéder à MinIO. US-02 réutilise le topic ; [US-06](../epic-02/us-06-bronze-history.md) charge l'historique dans `lake/bronze/history/`.
