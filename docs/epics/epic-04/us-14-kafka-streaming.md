# US-14 — Kafka et Spark Structured Streaming

## 1. Objectif

Publier un flux continu de transactions Kafka à 20 événements par seconde et le consommer avec Spark Structured Streaming sur le cluster distribué.

Cette US fournit une source Kafka réutilisable pour les traitements streaming des prochaines User Stories.

## 2. Livrables

| Fichier | Responsabilité |
|---|---|
| `spark/streaming/kafka_source.py` | Source Kafka streaming configurable |
| `spark/streaming/tests/test_kafka_source.py` | Tests du contrat de la source |
| `producer/tests/test_kafka_integration.py` | Validation réelle du producteur Kafka |
| `notebooks/06_us14_kafka_streaming.ipynb` | Validation de la consommation distribuée |

## 3. Utilisation

### Préparer l'infrastructure

Depuis la racine du projet :

```powershell
docker compose up -d
docker compose ps -a
docker compose logs kafka-init
```

Vérifier que Kafka est `healthy` et que `kafka-init` est terminé avec le statut `Exited (0)`.

Le topic `transactions` est automatiquement initialisé avec trois partitions et un facteur de réplication de 1.

Consulter les [améliorations de l'infrastructure](../../improvements.md).

### Consommer le flux

Ouvrir [JupyterLab](http://localhost:8888) et exécuter le [notebook de validation](../../../notebooks/06_us14_kafka_streaming.ipynb) jusqu'à l'initialisation des offsets Kafka.

Lorsque le notebook affiche `Kafka source ready`, lancer le producteur depuis PowerShell :

```powershell
& .\producer\.venv\Scripts\python.exe -m producer `
    --mode kafka `
    --bootstrap-servers localhost:29092 `
    --topic transactions `
    --rate 20 `
    --max-events 1000
```

Après la fin de la publication, exécuter les cellules restantes du notebook pour analyser les micro-batches, vérifier les offsets et libérer les ressources Spark.

Aucun autre producteur ne doit publier simultanément dans le topic pendant cette validation.

### Exécuter les tests

Tests de la source Kafka :

```powershell
docker compose exec -T jupyter /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false `
    --py-files /home/spark/spark/streaming/kafka_source.py `
    /home/spark/spark/streaming/tests/test_kafka_source.py
```

Tests du producteur et de son intégration Kafka :

```powershell
& .\producer\.venv\Scripts\python.exe -m unittest -v producer.tests.test_producer

& .\producer\.venv\Scripts\python.exe -m unittest -v producer.tests.test_kafka_integration
```

Le test d'intégration publie réellement 1 000 événements supplémentaires dans Kafka.

## 4. Validation

### Publication Kafka

| Indicateur | Résultat |
|---|---:|
| Événements publiés | 1 000 |
| Événements consommés | 1 000 |
| Débit cible | 20 événements/s |
| Débit observé | 20,06 événements/s |
| Durée de publication | 49,80 s |
| Événements uniques | 980 |
| Doublons | 20 (2 %) |
| Événements uniques tardifs | 49 (5 %) |
| Retard maximal observé | 891,01 s |
| Distribution par partition | 337 / 331 / 332 |

### Consommation Spark

La validation est réalisée sur le cluster `spark://spark-master:7077`, avec deux Workers, un Memory Sink et un trigger de cinq secondes.

Les assertions du notebook vérifient :

- La consommation effective des 1 000 nouveaux événements.
- L'exécution de plusieurs micro-batches non vides.
- La consommation des trois partitions Kafka.
- La continuité des offsets, sans perte ni répétition d'offsets.
- L'arrêt propre de la requête streaming.

Les doublons métier et les événements tardifs sont conservés.

### Tests automatiques

| Suite | Résultat |
|---|---|
| Tests de la source Kafka | 5/5 réussis |
| Tests métier du producteur | 10/10 réussis |
| Test d'intégration Kafka | 1/1 réussi |
| Assertions du notebook | Réussies |

### Preuves de validation

- [Configuration du topic Kafka](../../screenshots/epic-04/us-14/01-kafka-topic.png)
- [Rapport d'intégration du producteur](../../screenshots/epic-04/us-14/02-producer-integration.png)
- [Cluster Spark distribué](../../screenshots/epic-04/us-14/03-distributed-streaming.png)
- [Exécution des tâches sur les Executors](../../screenshots/epic-04/us-14/04-streaming-executors.png)
- [Résultats des micro-batches et des offsets](../../../notebooks/06_us14_kafka_streaming.ipynb)

## 5. Réutilisation

Depuis Jupyter, avec une SparkSession active :

```python
import sys

sys.path.insert(0, "/home/spark")

from spark.streaming.kafka_source import read_kafka_stream

raw_stream = read_kafka_stream(spark)
```

Configuration par défaut :

| Paramètre | Valeur |
|---|---|
| `bootstrap_servers` | `kafka:9092` |
| `topic` | `transactions` |
| `starting_offsets` | `latest` |

Les paramètres peuvent être personnalisés lors de l'appel.

Le DataFrame retourné conserve les colonnes Kafka : `key`, `value`, `topic`, `partition`, `offset`, `timestamp` et `timestampType`.

L'option `latest` permet de consommer les nouvelles publications, tandis que `earliest` permet de relire l'historique disponible. Lors d'une reprise avec un checkpoint existant, les offsets enregistrés dans celui-ci sont prioritaires.

La source ne réalise ni parsing JSON, ni filtrage, ni déduplication, ni agrégation.

Elle constitue le point d'entrée commun des prochaines US :

- **US-15 :** parsing JSON et affichage console.
- **US-16 :** persistance des transactions dans MinIO Bronze.
- **US-17 :** agrégations streaming et gestion des événements tardifs.

Le Memory Sink utilisé dans le notebook est réservé à la validation sur un volume limité et ne constitue pas un stockage persistant.
