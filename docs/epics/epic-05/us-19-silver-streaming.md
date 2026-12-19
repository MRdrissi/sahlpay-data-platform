# US-19 — Silver streaming : validation, déduplication et enrichissement

## 1. Objectif

Alimenter en continu la couche Silver `s3a://lake/silver/transactions_clean/`
à partir du flux Kafka parsé de l'[EPIC-04](../epic-04/README.md) :
transactions validées, une seule ligne par couple `(tx_id, status)`,
enrichies par le référentiel commerçants, écrites en Parquet partitionné
par `city` et `event_date`, avec un checkpoint dédié.

Le Silver batch de l'[US-12](../epic-03/us-12-silver-parquet.md)
(`transactions_history/`) reste inchangé.

```mermaid
flowchart LR
    K[(Kafka transactions)] --> S[read_kafka_stream US-14]
    S --> P[parse_transactions US-15]
    P --> V[Filtres US-12]
    V --> D[Watermark 15 min + dropDuplicatesWithinWatermark]
    D --> J[Jointure broadcast merchants]
    J --> E[amount_band US-11 + event_date]
    E --> O[(Parquet Silver city/event_date)]
```

## 2. Livrables

| Sous-tâche | Livrable |
|---|---|
| ST-19-01 | [Contrat Silver](../../../spark/streaming/silver_contract.py), [fixtures](../../../spark/streaming/tests/fixtures/silver/README.md), [tests](../../../spark/streaming/tests/test_silver_contract.py) |
| ST-19-02 | [`validate_and_deduplicate()`](../../../spark/streaming/silver_dedup.py), [tests](../../../spark/streaming/tests/test_silver_dedup.py) |
| ST-19-03 | [`enrich_transactions()`](../../../spark/streaming/silver_enrichment.py), [tests](../../../spark/streaming/tests/test_silver_enrichment.py) |
| ST-19-04 | [`to_silver()` et `start_silver_sink()`](../../../spark/streaming/silver_sink.py), [script de lancement](../../../spark/streaming/run_silver_stream.py), [tests locaux](../../../spark/streaming/tests/test_silver_sink.py), [test Kafka → MinIO](../../../spark/streaming/tests/test_silver_kafka_to_parquet.py) |
| ST-19-05 | Exécution réelle et présente documentation |

Les noms de fichiers ne portent pas le numéro d'US, contrairement à Jira
(`us19_silver_contract.py`, `run_us19_silver.py`).

### Contrat Silver

`SILVER_CLEAN_SCHEMA` = les 10 champs de `TRANSACTION_SCHEMA`
([US-09](../epic-03/us-09-dataframe-loading.md)), importés et non redéfinis,
suivis de :

| Colonne | Type | Origine |
|---|---|---|
| `merchant_name` | string | `merchants.name`, `null` pour P2P et commerçant inconnu |
| `merchant_category` | string | `merchants.category`, idem |
| `amount_band` | string | `add_amount_band_native` (US-11) |
| `event_date` | date | `to_date(event_time)` en UTC |

| Constante | Valeur |
|---|---|
| `SILVER_CLEAN_PATH` | `s3a://lake/silver/transactions_clean/` |
| `SILVER_CHECKPOINT_PATH` | `s3a://lake/checkpoints/silver_transactions_clean/` |
| `PARTITION_COLUMNS` | `("city", "event_date")` |
| `DEDUP_WATERMARK` | `15 minutes` sur `event_time` |
| `DEDUP_KEY` | `("tx_id", "status")`, repris de `us12_cleaning` |

### Traitements

| Fonction | Rôle |
|---|---|
| `validate_and_deduplicate(df)` | `filter_required_fields` et `filter_business_values` (US-12), puis watermark et `dropDuplicatesWithinWatermark`. En batch : `dropDuplicates`, Spark 3.5 refusant l'autre opérateur. |
| `enrich_transactions(df, merchants)` | Jointure gauche stream-static `broadcast` sur `payee_id = merchant_id`, `amount_band`, `event_date`, colonnes dans l'ordre du contrat. Refuse une session non UTC. |
| `to_silver(df, merchants)` | Enchaîne les deux fonctions précédentes. |
| `start_silver_sink(df, …)` | Parquet `append`, `partitionBy(city, event_date)`, trigger 10 s ou `available_now`. Refuse un DataFrame batch et une destination personnalisée associée au checkpoint de production (modèle US-16). |

Aucun module existant n'a été modifié.

## 3. Utilisation

Prérequis : infrastructure démarrée, `kafka-init` en `Exited (0)`,
référentiel `s3a://lake/bronze/reference/merchants.json` présent dans MinIO.

### Tests sans Kafka

```powershell
foreach ($t in "test_silver_contract.py", "test_silver_dedup.py", "test_silver_enrichment.py", "test_silver_sink.py") {
  docker compose exec -T -e PYTHONPATH=/home/spark:/opt/spark/python `
    jupyter /opt/spark/bin/spark-submit --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false --conf spark.log.level=ERROR `
    "/home/spark/spark/streaming/tests/$t"
}
```

### Test Kafka → MinIO

Désactivé par défaut. Créer un topic vide et unique, puis activer le test.
Le topic et les objets `s3a://lake/tests/silver/<runId>/` sont conservés.

```powershell
# 1. Identifiant unique du test
$runId = [guid]::NewGuid().ToString("N")

# 2. Topic Kafka de test vide (1 partition)
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
    --bootstrap-server kafka:9092 `
    --create --topic "sahlpay-silver-test-$runId" `
    --partitions 1 --replication-factor 1

# 3. Test Kafka -> Silver Parquet dans MinIO
docker compose exec -T `
    -e PYTHONPATH=/home/spark:/opt/spark/python `
    -e SAHLPAY_RUN_KAFKA_TESTS=1 `
    -e "SAHLPAY_SILVER_RUN_ID=$runId" `
    jupyter /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false `
    --conf spark.log.level=ERROR `
    /home/spark/spark/streaming/tests/test_silver_kafka_to_parquet.py
```

### Exécution réelle

Terminal 1, avec les deux workers démarrés
(`docker compose up -d spark-worker-1 spark-worker-2`) :

```powershell
docker compose exec -T `
    -e PYTHONPATH=/home/spark:/opt/spark/python `
    jupyter /opt/spark/bin/spark-submit `
    --master spark://spark-master:7077 `
    --conf spark.driver.host=jupyter `
    --conf spark.ui.showConsoleProgress=false `
    --total-executor-cores 4 --executor-memory 1g `
    /home/spark/spark/streaming/run_silver_stream.py --duration 180
```

Terminal 2, après le message `Silver stream started` :

```powershell
& .\producer\.venv\Scripts\python.exe -m producer `
    --mode kafka --bootstrap-servers localhost:29092 `
    --topic transactions --rate 20 --max-events 1000
```

Le script écrit dans les chemins de production et reprend depuis son
checkpoint à chaque lancement (`latest` au premier démarrage).

### Contrôle de Silver

Exécuter le [notebook de contrôle](../../../notebooks/08_us19_silver_quality_check.ipynb)
dans [JupyterLab](http://localhost:8888). Il contient le code suivant :

```python
import os
import sys

sys.path.insert(0, "/home/spark")

from pyspark.sql import SparkSession

from spark.streaming.silver_contract import (
    DEDUP_KEY,
    SILVER_CLEAN_PATH,
    SILVER_CLEAN_SCHEMA,
)

spark = (
    SparkSession.builder
    .appName("SahlPay-Silver-Check")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

silver = (
    spark.read.schema(SILVER_CLEAN_SCHEMA)
    .parquet(SILVER_CLEAN_PATH)
    .select(*SILVER_CLEAN_SCHEMA.fieldNames())
)

print("Schema OK  :", silver.schema == SILVER_CLEAN_SCHEMA)
print("Rows       :", silver.count())
print("Duplicates :", silver.groupBy(*DEDUP_KEY).count().filter("count > 1").count())
print("Partitions :", silver.select("city", "event_date").distinct().count())
silver.groupBy("type").count().show()
```

## 4. Validation

Exécutions du 18 décembre 2026, Spark 3.5.7.

### Tests automatisés

| Suite | Résultat |
|---|---:|
| `test_silver_contract.py` | 14/14 |
| `test_silver_dedup.py` | 10/10 |
| `test_silver_enrichment.py` | 11/11 |
| `test_silver_sink.py` | 8/8 |
| `test_silver_kafka_to_parquet.py` (opt-in) | 1/1 |
| **Total US-19** | **44/44** |

Les [fixtures](../../../spark/streaming/tests/fixtures/silver/README.md)
contiennent 15 lignes : 15 − 5 invalides − 2 doublons = **8 lignes Silver**,
dont 5 P2M avec commerçant, 1 commerçant inconnu (`M-999`) et 2 P2P.
Le plan physique de l'enrichissement contient `BroadcastHashJoin`.

### Test Kafka → MinIO

Run `2e456e4ff1cb455989495cc01baae378`, une vague par fichier de fixtures,
chaque vague reprenant le même checkpoint :

| Vague | Publiés | Silver cumulé | Observation |
|---:|---:|---:|---|
| 1 | 10 | 5 | 5 invalides exclus |
| 2 | 3 | 7 | Doublon de TX-101 supprimé après reprise : l'état survit au redémarrage |
| 3 | 2 | 8 | Doublon de TX-104 écarté comme tardif (`numRowsDroppedByWatermark = 1`) |

6 partitions `city=…/event_date=…`, `_spark_metadata/`, checkpoint
`offsets/`, `commits/` (0 à 5) et `state/` présents ; même `query.id`
pour les trois vagues.

### Exécution réelle

Cluster de 2 workers (4 cœurs), trigger de 10 s, producteur à
20 événements/s, chemins de production :

| Indicateur | Résultat |
|---|---:|
| Micro-batches | 11, dont 5 non vides |
| Événements Kafka lus | 1 000 |
| Lignes Silver écrites | 980 |
| Doublons `(tx_id, status)` supprimés | 20 (2 % du producteur) |
| Événements écartés par le watermark | 0 |
| Doublons dans Silver après relecture | **0** |
| Lecture batch avec `SILVER_CLEAN_SCHEMA` | Sans erreur, schéma identique |
| Partitions `city/event_date` | 10 |
| P2M / P2P | 600 / 380 |
| P2M sans commerçant | 0 |
| `amount_band` eleve / standard / micro | 561 / 372 / 47 |

Le premier micro-batch est vide : la requête lit à partir de `latest`
et démarre avant le producteur. Les retards du producteur (jusqu'à
900 s) restent dans le watermark de 15 minutes.

### Comportement de la déduplication

Le watermark vaut `max(event_time) − 15 min`, calculé en fin de
micro-batch ; une clé reste en état jusqu'à ce que le watermark dépasse
`event_time + 15 min`, et l'éviction a lieu en fin de micro-batch.

- Clé encore en état : le doublon est supprimé, même antérieur au watermark.
- Clé évincée : la ligne est antérieure au watermark et écartée comme tardive.
- Un doublon exact n'atteint donc jamais Silver. Seul un même couple
  `(tx_id, status)` avec un `event_time` différent de plus de 15 minutes
  pourrait apparaître deux fois ; le producteur n'émet que des copies exactes.

### Captures

[Tests contrat](../../screenshots/epic-05/us-19/01-silver-contract-tests.png) ·
[Tests déduplication](../../screenshots/epic-05/us-19/02-silver-dedup-tests.png) ·
[Tests enrichissement](../../screenshots/epic-05/us-19/03-silver-enrichment-tests.png) ·
[Vagues Kafka](../../screenshots/epic-05/us-19/04-silver-kafka-waves.png) ·
[Partitions MinIO](../../screenshots/epic-05/us-19/05-minio-silver-partitions.png) ·
[Contrôle Silver réel](../../screenshots/epic-05/us-19/06-silver-quality-check.png)
([notebook](../../../notebooks/08_us19_silver_quality_check.ipynb))

### Limites

- Reprise validée après arrêt normal uniquement ; pannes brutales et
  conditions de l'exactly-once relèvent de l'[US-22](https://mouadfekkak2002-1793825694478.atlassian.net/browse/SBD-29).
- Le référentiel commerçants est lu une fois au démarrage : une mise à
  jour impose de relancer la requête.
- Chaque micro-batch écrit un fichier par partition touchée ; aucun
  compactage des petits fichiers n'est réalisé.
- Les tests utilisent `local[2]` ; seule l'exécution réelle utilise le cluster.

## 5. Réutilisation

Lecture de Silver, en batch ou en streaming (US-20, US-21) :

```python
from spark.streaming.silver_contract import (
    SILVER_CLEAN_PATH,
    SILVER_CLEAN_SCHEMA,
)

silver_batch = spark.read.schema(SILVER_CLEAN_SCHEMA).parquet(SILVER_CLEAN_PATH)
silver_stream = spark.readStream.schema(SILVER_CLEAN_SCHEMA).parquet(SILVER_CLEAN_PATH)
```

Composer la chaîne sur une autre source :

```python
from spark.batch.dataframe_loader import load_merchants
from spark.streaming.silver_sink import start_silver_sink, to_silver

silver = to_silver(transactions, load_merchants(spark))
query = start_silver_sink(
    silver,
    destination_path="s3a://lake/tests/silver/<id>/data/",
    checkpoint_path="s3a://lake/checkpoints/<id>/",
)
```

Points d'attention :

- Session Spark en UTC obligatoire : `event_date` détermine la partition.
- Fixer `spark.sql.shuffle.partitions` (4 en production) avant le premier
  démarrage : la valeur est figée dans le checkpoint.
- Supprimer ensemble données et checkpoint pour repartir de zéro ;
  ne jamais réutiliser un checkpoint avec une autre destination.
- Le référentiel doit avoir des `merchant_id` uniques et non nuls :
  un doublon dupliquerait des transactions.

[Conventions de documentation](../../conventions/docu.md) ·
[Retour au projet](../../../README.md)
