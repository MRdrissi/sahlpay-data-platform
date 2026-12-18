# US-15 — Parsing JSON et Console Sink

## 1. Objectif

Transformer les messages binaires provenant de Kafka en transactions structurées et typées, puis afficher les nouvelles transactions dans la console Spark à chaque micro-batch.

Le pipeline réutilise la source Kafka de l'US-14 et le schéma commun des transactions de l'US-09.

## 2. Livrables

| Fichier | Responsabilité |
|---|---|
| `spark/streaming/json_parser.py` | Parsing JSON des transactions |
| `spark/streaming/console_sink.py` | Affichage streaming en mode append |
| `spark/streaming/tests/test_json_parser.py` | Tests déterministes du parser |
| `spark/streaming/tests/test_console_sink.py` | Tests du Console Sink |
| `notebooks/07_us15_structured_streaming.ipynb` | Validation du pipeline complet |

## 3. Utilisation

### Préparer l'infrastructure

Depuis la racine du projet :

```powershell
docker compose up -d
docker compose ps -a
```

Vérifier la disponibilité de Kafka, du cluster Spark et de Jupyter, conformément à la [documentation US-14](us-14-kafka-streaming.md).

### Exécuter le pipeline

Ouvrir [JupyterLab](http://localhost:8888) et exécuter le [notebook de validation](../../../notebooks/07_us15_structured_streaming.ipynb) jusqu'au message `Kafka source ready`.

Lancer ensuite le producteur depuis PowerShell :

```powershell
& .\producer\.venv\Scripts\python.exe -m producer `
    --mode kafka `
    --bootstrap-servers localhost:29092 `
    --topic transactions `
    --rate 20 `
    --max-events 1000
```

Après la publication, exécuter les cellules restantes pour vérifier la consommation, la continuité des offsets et la conservation des transactions.

Les tableaux du Console Sink sont affichés dans la sortie du Driver Spark. Si nécessaire, consulter les logs Jupyter :

```powershell
docker compose logs -f --tail 100 jupyter
```

Aucun autre producteur ne doit publier simultanément pendant cette validation.

### Exécuter les tests

Parser JSON :

```powershell
docker compose exec -T `
    -e PYTHONPATH=/home/spark:/opt/spark/python `
    jupyter /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false `
    /home/spark/spark/streaming/tests/test_json_parser.py
```

Console Sink :

```powershell
docker compose exec -T `
    -e PYTHONPATH=/home/spark:/opt/spark/python `
    jupyter /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false `
    /home/spark/spark/streaming/tests/test_console_sink.py
```

Ces tests sont indépendants de Kafka.

## 4. Validation

### Contrat de données

Le parser utilise `from_json()` et le schéma `TRANSACTION_SCHEMA` défini dans `spark/batch/dataframe_loader.py`.

| Champ | Type Spark |
|---|---|
| `tx_id` | StringType |
| `type` | StringType |
| `payer_wallet` | StringType |
| `payee_id` | StringType |
| `device_id` | StringType |
| `city` | StringType |
| `channel` | StringType |
| `status` | StringType |
| `amount_mad` | DecimalType(18, 2) |
| `event_time` | TimestampType |

Les timestamps sont interprétés en UTC. Les messages JSON malformés sont rejetés en mode `FAILFAST`, tandis que les champs manquants restent nullables.

Le parsing conserve les doublons métier et les événements tardifs valides.

### Validation streaming

Le notebook utilise le cluster Spark distribué, un trigger de cinq secondes et un lot contrôlé de 1 000 événements Kafka.

Les assertions vérifient :

- La conformité du schéma des transactions.
- La consommation des 1 000 événements.
- L'exécution de plusieurs micro-batches non vides.
- La continuité des offsets Kafka.
- La conservation du contenu et des occurrences des transactions lors du parsing.
- La conservation des doublons et des événements tardifs.
- L'arrêt propre de la requête streaming.

La conservation du contenu est vérifiée par une relecture Batch des mêmes messages Kafka, bornée par les offsets initiaux et finaux de la requête streaming.

Les résultats expérimentaux détaillés sont conservés dans les outputs du notebook.

### Tests automatiques

| Suite | Nombre de tests |
|---|---:|
| Source Kafka | 5 |
| Parser JSON | 10 |
| Console Sink | 4 |
| **Total** | **19** |

Le test réel du Console Sink utilise deux fichiers JSON et l'option `maxFilesPerTrigger=1`. Il a validé deux micro-batches non vides contenant chacun une transaction, ainsi que l'arrêt propre de la requête.

### Preuves de validation

- [Notebook de validation](../../../notebooks/07_us15_structured_streaming.ipynb)
- [Affichage des micro-batches dans la console](../../screenshots/epic-04/us-15/)

## 5. Réutilisation

Depuis Jupyter, avec une SparkSession active :

```python
import sys

sys.path.insert(0, "/home/spark")

from spark.streaming.kafka_source import read_kafka_stream
from spark.streaming.json_parser import parse_transactions
from spark.streaming.console_sink import start_console_sink

raw_stream = read_kafka_stream(spark)
transactions = parse_transactions(raw_stream)

query = start_console_sink(transactions)
```

### Configuration du Console Sink

| Paramètre | Valeur par défaut |
|---|---|
| `processing_time` | `"5 seconds"` |
| `num_rows` | `20` |
| `truncate` | `False` |
| Output mode | `append` |

Exemple de configuration personnalisée :

```python
query = start_console_sink(
    transactions,
    processing_time="10 seconds",
    num_rows=50,
    truncate=False,
)
```

Le paramètre `num_rows` limite uniquement le nombre de lignes affichées, et non le nombre de transactions traitées.

La fonction retourne une `StreamingQuery` permettant de consulter les métriques et d'arrêter la consommation :

```python
query.lastProgress
query.recentProgress
query.stop()
```

Le Console Sink est réservé à l'observation et au débogage. Il ne fournit aucun stockage persistant.

Le DataFrame retourné par `parse_transactions()` constitue une entrée réutilisable pour les prochaines US, notamment la persistance Bronze, les agrégations, les watermarks et la déduplication.

Aucun nettoyage métier, filtrage ou mécanisme de déduplication n'est appliqué dans cette US.
