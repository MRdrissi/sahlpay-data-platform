# US-08 — Analyse de l'exécution Spark

## Objectif

Observer transformations/actions, lineage, DAG, stages, tasks et shuffles des traitements RDD d'US-07.

## Livrables

[Notebook d'analyse](../../../notebooks/05_us08_spark_execution_analysis.ipynb), utilisant le [module US-07](../../../spark/batch/us07_rdd.py) et la source `s3a://lake/bronze/history/transactions_history.jsonl`. Les captures sont liées ci-dessous à leurs emplacements actuels.

## Utilisation

Préparer [l'historique US-06](us-06-bronze-history.md#utilisation) et les [dépendances Spark](../epic-01/us-03-dependencies.md). PowerShell à la racine :

```powershell
docker compose up -d --build minio spark-master spark-worker-1 spark-worker-2 jupyter
docker compose cp .\spark\batch jupyter:/tmp
```

Ouvrir `05_us08_spark_execution_analysis.ipynb` dans Jupyter (http://localhost:8888), redémarrer le kernel et exécuter les cellules dans l'ordre. `sc.addPyFile("/tmp/batch/us07_rdd.py")` distribue le module aux Executors ; `sys.path` seul ne suffit pas.

Garder la session active pendant l'inspection de http://localhost:4040. Le notebook ne contient pas de cellule d'arrêt : exécuter **`spark.stop()` après l'observation** pour libérer le cluster.

## Validation

| Opération observée | Catégorie / contrôle |
|---|---|
| `map`, `filter`, `mapValues` | Transformations narrow, locales aux partitions |
| `reduceByKey` | Transformation wide avec shuffle dans ce traitement |
| `count`, `collect`, `takeOrdered` | Actions déclenchant les calculs |
| `cache` | Persistance après matérialisation ; 2 partitions, 2,3 MiB observées |
| `toDebugString()` | Lineage contenant `HadoopRDD`, `PythonRDD`, `ShuffledRDD` |

Les assertions retrouvent **1 919 P2M COMPLETED à Marrakech**, **4 755 142,96 MAD**, moyenne **2 477,93 MAD** (`VALIDATION OK`). Jobs observés : `SUCCEEDED`.

Agrégation observée :

| Mesure | Stage 1 : préparation du shuffle | Stage 2 : agrégation finale |
|---|---|---|
| Tasks | 2/2 | 2/2 |
| Durée | 0,7 s | 0,8 s |
| Shuffle | Write : 236 B | Read : 236 B |

Les tasks observées s'exécutent sur `spark-worker-1` ; cette expérience ne prouve pas l'utilisation simultanée des deux Workers. Preuves : [DAG](../../screenshots/epic-02/us-08/01-dag-agregation.png), [tasks](../../screenshots/epic-02/us-08/02-taches-stage-2.png).

Expériences sur **32 123 événements P2M**, à partir du même RDD mis en cache :

| Traitement | Stages | Shuffle observé |
|---|---:|---:|
| `filter + map + count` | 1 | 0 B |
| `summarize_by_city` (`reduceByKey + collect`, montant et effectif) | 2 | 910 B |
| `reduceByKey(add)` (montant seul) | 2 | 838 B lus/écrits ; 1,800 s Python |
| `groupByKey().mapValues(sum)` (montant seul) | 2 | 215,4 KiB lus/écrits ; 1,206 s Python |

Les deux dernières opérations produisent les mêmes totaux par ville ; `groupByKey` redistribue environ **263 fois** plus de données. Preuves : [reduceByKey](../../screenshots/epic-02/us-08/03-shuffle-reduce-by-key.png), [groupByKey](../../screenshots/epic-02/us-08/04-shuffle-group-by-key.png).

## Réutilisation

Identifier les actions, inspecter `toDebugString()`, puis relever Jobs, Stages, Tasks et Shuffle Read/Write dans Spark UI. Le notebook nomme les expériences avec `setJobGroup` (`US08-ST05-A`, `US08-ST05-B`, `US08-ST05-REDUCE`, `US08-ST05-GROUP`).

Les identifiants, durées, volumes de shuffle et partitions dépendent de l'environnement et de l'exécution. Ces mesures limitées ne sont **pas un benchmark** : conserver source, périmètre, partitionnement et état du cache pour les futures comparaisons RDD/DataFrames/SQL.
