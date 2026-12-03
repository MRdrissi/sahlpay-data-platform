# US-17 — Agrégations par ville/statut et watermark de 10 minutes

## 1. Objectif

Agréger en continu les transactions Kafka par ville et statut, puis par
fenêtre de temps avec un watermark de 10 minutes, et prouver le
comportement face aux événements tardifs.

Le pipeline réutilise la source [US-14](us-14-kafka-streaming.md), le
parser [US-15](us-15-json-streaming.md) et le contrat
[TRANSACTION_SCHEMA](../../../spark/batch/dataframe_loader.py). Les règles
de calcul sont celles d'[US-10](../epic-03/us-10-structured-analytics.md) :
doublons conservés, totaux décimaux, moyennes arrondies au centime.

```mermaid
flowchart LR
    K[(Kafka transactions)] --> S[read_kafka_stream US-14]
    S --> P[parse_transactions US-15]
    P --> A[aggregate_by_city_status]
    P --> W[aggregate_with_watermark]
    A --> C[Console complete, toutes les 5 s]
    W --> M[Append : fenêtres définitives]
```

## 2. Livrables

| Sous-tâche | Livrable |
|---|---|
| ST-17-01 | [`aggregate_by_city_status()`](../../../spark/streaming/us17_aggregations.py) et [tests](../../../spark/streaming/tests/test_us17_aggregations.py) |
| ST-17-02 | [Console `complete`](../../../spark/streaming/us17_console.py), [démonstration Kafka](../../../spark/streaming/run_us17_console.py), [tests](../../../spark/streaming/tests/test_us17_console.py) |
| ST-17-03 | [`aggregate_with_watermark()`](../../../spark/streaming/us17_aggregations.py) et [tests](../../../spark/streaming/tests/test_us17_watermark.py) |
| ST-17-04 | [Scénario déterministe](../../../spark/streaming/us17_late_events.py), [démonstration Kafka](../../../spark/streaming/run_us17_late_events.py), [tests](../../../spark/streaming/tests/test_us17_late_events.py) |
| ST-17-05 | Validation finale et présente documentation |

Colonnes produites :

| Fonction | Colonnes |
|---|---|
| `aggregate_by_city_status` | `city`, `status`, `event_count`, `total_mad`, `average_mad` |
| `aggregate_with_watermark` | `window_start`, `window_end`, `city`, `status`, `event_count`, `total_mad`, `average_mad` |

| Paramètre | Valeur par défaut |
|---|---|
| `WATERMARK_DELAY` | `10 minutes` sur `event_time` |
| `WINDOW_DURATION` | `5 minutes`, fenêtres tumbling |
| Console : trigger / lignes | `5 seconds` / 50 (10 villes × 5 statuts) |

Les deux fonctions acceptent un DataFrame batch ou streaming et lèvent
`ValueError` si une colonne du contrat manque.

## 3. Utilisation

Prérequis : infrastructure démarrée et `kafka-init` en `Exited (0)`
([améliorations 01 et 02](../../improvements.md)). Le dossier `spark/`
est monté dans Jupyter : aucune copie n'est nécessaire.

### Tests (sans Kafka)

```powershell
$tests = "test_us17_console.py", "test_us17_watermark.py", "test_us17_late_events.py"
foreach ($t in $tests) {
  docker compose exec -T `
    -e PYTHONPATH=/home/spark:/opt/spark/python `
    jupyter /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false `
    "/home/spark/spark/streaming/tests/$t"
}

docker compose exec -T jupyter /opt/spark/bin/spark-submit `
  --master "local[2]" `
  --conf spark.ui.showConsoleProgress=false `
  --py-files /home/spark/spark/batch/dataframe_loader.py,/home/spark/spark/streaming/us17_aggregations.py `
  /home/spark/spark/streaming/tests/test_us17_aggregations.py
```

### Console `complete` sur Kafka

Terminal 1, fermer d'abord les sessions Spark ouvertes dans Jupyter :

```powershell
docker compose exec -T `
  -e PYTHONPATH=/home/spark:/opt/spark/python `
  jupyter /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.driver.host=jupyter `
  --conf spark.ui.showConsoleProgress=false `
  --total-executor-cores 4 --executor-memory 1g `
  /home/spark/spark/streaming/run_us17_console.py --duration 90
```

Terminal 2, après le message `US-17 console started` :

```powershell
& .\producer\.venv\Scripts\python.exe -m producer `
    --mode kafka --bootstrap-servers localhost:29092 `
    --topic transactions --rate 20 --max-events 1000
```

### Scénario des événements tardifs sur Kafka

Le script publie lui-même le scénario : ne lancer aucun producteur.

```powershell
docker compose exec -T `
  -e PYTHONPATH=/home/spark:/opt/spark/python `
  jupyter /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.driver.host=jupyter `
  --conf spark.ui.showConsoleProgress=false `
  --total-executor-cores 4 --executor-memory 1g `
  /home/spark/spark/streaming/run_us17_late_events.py
```

Les démonstrations n'utilisent que des fonctions natives : aucun module
Python n'est envoyé aux executors.

## 4. Validation

Exécutions du 3 décembre 2026, Spark 3.5.7.

| Suite | Résultat |
|---|---:|
| `test_us17_aggregations.py` | 5/5 |
| `test_us17_console.py` | 5/5 |
| `test_us17_watermark.py` | 7/7 |
| `test_us17_late_events.py` | 6/6 |
| **Total US-17** | **23/23** |

### Console `complete`

Producteur à 20 événements/s, cluster de 2 workers, trigger de 5 s :
12 micro-batches dont 8 non vides, environ 107 événements par batch,
751 événements agrégés. Le tableau est réaffiché en entier et trié ;
Rabat COMPLETED passe de 32 au batch 1 à 69 au batch 2, ce qui confirme
la conservation de l'état.

Les 4 batches vides précèdent le lancement du producteur. La requête lit
à partir de `latest` et s'arrête après 90 s : les événements publiés
ensuite restent dans Kafka mais ne sont pas agrégés.

### Watermark et événements tardifs

Fenêtres de 5 minutes, watermark de 10 minutes, une étape par micro-batch :

| Étape | Événement | Watermark | Résultat |
|---|---|---|---|
| 1 | 10:00, 10:02 | 09:52 | Fenêtre [10:00-10:05) ouverte |
| 2 | 10:16 | 10:06 | [10:00-10:05) définitive, émise avec 2 |
| 3 | 10:08 (8 min de retard) | 10:06 | Fenêtre ouverte : **accepté** |
| 4 | 10:03 (13 min de retard) | 10:06 | Fenêtre clôturée : **ignoré**, `numRowsDroppedByWatermark = 1` |
| 5 | 10:31 | 10:21 | [10:05-10:10) et [10:15-10:20) émises |

Résultat en mode append, identique en test et sur Kafka :
`{10:00: 2, 10:05: 1, 10:15: 1}`, une ligne ignorée. Chaque fenêtre
n'est émise qu'une fois ; [10:30-10:35) reste ouverte.

Sans watermark, Spark refuse le mode append sur une agrégation.

### Captures

[Tests agrégations](../../screenshots/epic-04/us-17/01-tests-agregations.png) ·
[Tests console](../../screenshots/epic-04/us-17/02-tests-console.png) ·
[Batches complete](../../screenshots/epic-04/us-17/03-console-complete-batches.png) ·
[Résumé micro-batches](../../screenshots/epic-04/us-17/04-resume-micro-batches.png) ·
[Tests watermark](../../screenshots/epic-04/us-17/05-tests-watermark.png) ·
[Non-régression](../../screenshots/epic-04/us-17/06-non-regression-agregations.png) ·
[Tests tardifs](../../screenshots/epic-04/us-17/07-tests-evenements-tardifs.png) ·
[Retard accepté](../../screenshots/epic-04/us-17/08-kafka-retard-accepte.png) ·
[Retard ignoré](../../screenshots/epic-04/us-17/09-kafka-retard-ignore.png) ·
[Bilan du scénario](../../screenshots/epic-04/us-17/10-kafka-bilan-scenario.png) ·
[Validation finale](../../screenshots/epic-04/us-17/11-validation-finale.png)

## 5. Réutilisation

Depuis Jupyter, avec une SparkSession active :

```python
import sys

sys.path.insert(0, "/home/spark")

from spark.streaming.kafka_source import read_kafka_stream
from spark.streaming.json_parser import parse_transactions
from spark.streaming.us17_aggregations import (
    aggregate_by_city_status,
    aggregate_with_watermark,
)

transactions = parse_transactions(read_kafka_stream(spark))

totals = aggregate_by_city_status(transactions)
windows = aggregate_with_watermark(
    transactions,
    watermark_delay="10 minutes",
    window_duration="5 minutes",
)
```

Choix du mode de sortie :

| Agrégation | `complete` | `update` | `append` |
|---|---|---|---|
| `aggregate_by_city_status` | Oui, état conservé sans limite | Oui | Refusé |
| `aggregate_with_watermark` | Possible, mais l'état n'est jamais libéré | Oui, état libéré | Oui, fenêtres définitives uniquement |

Points d'attention pour les US suivantes :

- Le producteur retarde des événements jusqu'à 900 s : ceux qui arrivent
  après la clôture de leur fenêtre sont ignorés. Suivre
  `numRowsDroppedByWatermark` dans `query.lastProgress`.
- Le watermark est mis à jour en fin de micro-batch ; le batch suivant,
  éventuellement vide, émet les fenêtres clôturées.
- Fixer `spark.sql.shuffle.partitions` avant le premier démarrage d'une
  requête avec état : la valeur est ensuite figée dans le checkpoint.
- Les durées sont réglables pour les fenêtres sliding et session
  d'[US-20](https://mouadfekkak2002-1793825694478.atlassian.net/browse/SBD-27).
