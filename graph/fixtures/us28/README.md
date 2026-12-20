# ST-28-01 — Contrat Parquet des signalements

[Le module partagé](../../graphframes/graph_analysis_contract.py) décrit une ligne par signalement. Un signalement est une piste à examiner. La détection relève de l’US-27.

| Champ | Type Spark | Sens |
| --- | --- | --- |
| `anomaly_type` | string | Partition Hive. Valeurs US-27 `shared_device`, `collector`, `transfer_cycle` |
| `entity_id` | string | Appareil, portefeuille collecteur ou premier portefeuille du cycle canonique |
| `members` | `array<string>` | Portefeuilles participants distincts. Pour un collecteur, ce sont les payeurs |
| `edges` | `array<struct<...>>` | Arêtes orientées qui justifient le signalement |
| `score` | double | Score US-27 fini, au moins égal à 1 pour les signalements retenus |
| `rule_version` | string | Version des règles, ici `us27-v1` |
| `detected_at` | timestamp | Instant de détection UTC, écrit en microsecondes |

Chaque arête contient `src`, `dst`, `relation` (chaînes), `tx_count` (bigint) et `total_mad` (decimal(28,2)). Le sens du transfert vient de `src` et `dst`. La liste triée des membres ne permet pas de reconstruire un cycle orienté. Pour `USES_DEVICE`, le montant vaut zéro.

## Jeu de test

[graph_analysis.json](graph_analysis.json) reprend neuf arêtes du [graphe US-23](../us23/edges.jsonl). Il fixe l’instant de détection pour rendre les comparaisons reproductibles.

| Type | Entité | Observation |
| --- | --- | --- |
| shared_device | D-FRAUD-SHARED-000 | 3 portefeuilles |
| collector | W-88999 | 3 payeurs, 45,00 MAD au total |
| transfer_cycle | W-88101 | W-88101 → W-88102 → W-88103 → W-88101, 480,00 MAD au total |

Ces trois lignes servent à tester le format. La validation des effectifs du graphe complet relève de ST-28-02.

## Reproduire les tests depuis la racine du dépôt

En local avec le JDK 17 et PySpark 3.5.7, les tests utilisent un dossier temporaire.

```powershell
python -m pytest -q -s graph/tests/test_us28_graph_analysis.py
```

Pour tester S3A avec le bucket MinIO `lake` existant et les identifiants du projet, utiliser Docker Compose.

```powershell
docker compose up -d minio spark-master spark-worker-1 spark-worker-2
powershell -NoProfile -ExecutionPolicy Bypass -File .\graph\run_us28_contract.ps1
```

Chaque exécution conserve un préfixe distinct `s3a://lake/_tests/us28/<uuid>/`. Ouvrir le dossier `graph_analysis/` indiqué par `Destination` pour voir les trois partitions. Son voisin `overwrite_check/` ne contient que le collecteur après le test de remplacement. Les tests ne modifient pas Gold.

## Lecture par Spark et le dashboard

Ouvrir la racine du jeu de données pour récupérer `anomaly_type` depuis les répertoires. Spark peut déplacer la colonne de partition en fin de schéma. La fonction de lecture restaure l’ordre du contrat.

```python
from graph.graphframes.graph_analysis_contract import read_graph_analysis

# test_uri est le chemin S3A imprimé par le lanceur.
signals = read_graph_analysis(spark, test_uri)
signals.groupBy("anomaly_type").count().show()
```

Avec PyArrow, utiliser le système de fichiers S3 déjà configuré pour MinIO et un chemin sans le préfixe `s3a://`.

```python
import pyarrow.dataset as ds

table = ds.dataset(
    test_uri.removeprefix("s3a://"),
    filesystem=minio_fs,
    format="parquet",
    partitioning="hive",
).to_table()
```

Pour ST-28-02, la destination prévue est `s3a://lake/gold/graph_analysis/`. Le writer exige un chemin explicite et un instantané complet non vide. L’écriture en mode `overwrite` statique remplace toutes les partitions de cette destination, y compris celles qui disparaissent du nouvel instantané. Cette opération sur S3A ne garantit pas une publication atomique.
