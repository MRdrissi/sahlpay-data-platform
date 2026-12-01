# US-03 — Dépendances Spark

## Objectif

Valider l'accès Spark à Kafka et MinIO ainsi que Parquet, Delta Lake, GraphFrames et GraphX.

## Livrables

- [spark-defaults.conf](../../../infrastructure/spark/spark-defaults.conf) : coordonnées Maven complètes, cache Ivy, S3A et extensions Delta, chargé automatiquement dans Jupyter.
- [Dockerfile](../../../infrastructure/jupyter/Dockerfile) et [Compose](../../../docker-compose.yaml) : paquets Python, montage de la configuration et volume `ivy_cache`.
- [Notebook des dépendances](../../../notebooks/03_us03_dependances.ipynb) et [test Scala GraphX](../../../graph/graphx/us03_graphx_test.scala).

Versions enregistrées : Spark/PySpark **3.5.7**, Scala **2.12.18**, Java **17.0.16**, Python du conteneur **3.10.12**, broker Kafka **3.9.1**.

| Dépendance JVM | Paquet Python / dépendance transitive relevée |
|---|---|
| `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7` | Client Kafka 3.4.1 |
| `org.apache.hadoop:hadoop-aws:3.3.4` | Hadoop 3.3.4 ; AWS SDK 1.12.262 |
| `io.delta:delta-spark_2.12:3.3.2` | `delta-spark==3.3.2` |
| `io.graphframes:graphframes-spark3_2.12:0.9.2` | `graphframes-py==0.9.2` |
| GraphX inclus dans Spark 3.5.7 | API Scala |

Conserver l'alignement Spark 3.5 / Scala 2.12, le connecteur Kafka à la version de Spark, `hadoop-aws` à celle du Hadoop embarqué et les couples JVM/Python ci-dessus. Le Dockerfile installe aussi `numpy==1.26.4`, `importlib_metadata==8.5.0`, `zipp==3.21.0` avec `--no-deps` pour éviter de réinstaller PySpark. GraphFrames utilise NumPy via `pyspark.ml`.

## Utilisation

Démarrer [US-01](us-01-infrastructure.md#utilisation) et créer le bucket avec [US-05](us-05-cluster-validation.md#utilisation). Commandes PowerShell à la racine :

```powershell
docker compose exec jupyter /opt/spark/bin/spark-submit --version
docker compose exec jupyter python3 -c "import sys, pyspark; print(sys.version.split()[0], pyspark.__version__)"
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --version
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
  --create --if-not-exists --topic us03-kafka-test --partitions 1 --replication-factor 1
```

Sur un topic de test **vide**, publier une seule fois les trois messages attendus par le notebook (contrat de test réduit à quatre champs) :

```powershell
@'
{"tx_id":"TX-TEST-001","status":"COMPLETED","amount_mad":150.0,"city":"Rabat"}
{"tx_id":"TX-TEST-002","status":"REJECTED","amount_mad":2500.0,"city":"Casablanca"}
{"tx_id":"TX-TEST-003","status":"INITIATED","amount_mad":45.5,"city":"Fes"}
'@ | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic us03-kafka-test
```

Ouvrir le notebook dans Jupyter et exécuter les cellules dans l'ordre. Il lit de `earliest` à `latest`, convertit `value` binaire en JSON avec un schéma explicite, puis écrit sous `s3a://lake/_tests/us03/parquet` et `s3a://lake/_tests/us03/delta`.

Pour les sessions suivantes, reprendre le [modèle US-05](us-05-cluster-validation.md#utilisation) en ajoutant **avant `getOrCreate()`** :

```python
import os
# À chaîner sur SparkSession.builder :
# .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
# .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
```

La configuration centrale fixe `spark.hadoop.fs.s3a.endpoint=http://minio:9000`, `path.style.access=true`, `connection.ssl.enabled=false`, `impl=org.apache.hadoop.fs.s3a.S3AFileSystem` et `aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider` (même préfixe S3A). Delta utilise `spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension` et `spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog`.

Après `spark.stop()` dans le notebook, lancer GraphX :

```powershell
Get-Content graph\graphx\us03_graphx_test.scala | docker compose exec -T jupyter /opt/spark/bin/spark-shell `
  --master spark://spark-master:7077 --name SahlPay-US03-GraphX `
  --conf spark.driver.host=jupyter --conf spark.driver.bindAddress=0.0.0.0 `
  --conf spark.executor.memory=1g --conf spark.cores.max=4
docker compose exec minio mc ls --recursive local/lake/_tests/us03/
```

## Validation

| Test | Résultat de référence |
|---|---|
| Kafka | 3 événements, partition 0, offsets 0–2 |
| Parquet | 3 lignes relues ; `_SUCCESS` et fichiers Snappy dans MinIO |
| Delta | Écriture initiale : 3 lignes ; append : 4 ; historique `WRITE`, time travel `versionAsOf=0` : 3 |
| GraphFrames | 4 sommets/4 arêtes ; `inDegrees` : D-1 = 3, W-2 = 1 ; paires partageant D-1 : (W-1,W-2), (W-1,W-3), (W-2,W-3) |
| GraphX | 6 sommets/5 arêtes ; degrés D-1 = 3, W-1/W-2 = 2, autres = 1 |
| GraphX composantes | {D-1,W-1,W-2,W-3} et {W-4,W-5}, identifiants minimaux 1 et 5 |
| GraphX `pageRank(0.0001)` | D-1 = 2,143 ; W-5 = 1,137 ; W-2 = 0,876 |

Les versions Delta **0/1** correspondent au premier passage ; le notebook enregistré montre aussi **2/3** après réexécution. `overwrite` n'efface pas l'historique Delta. Republier les messages Kafka augmente également l'effectif : les références supposent les données de test initiales.

Preuves conservées :

- Versions : [Spark/Scala/Java](../../screenshots/epic-01/us-03/01-versions-spark-scala-java.png), [Python/PySpark](../../screenshots/epic-01/us-03/02-versions-python-pyspark.png), [Kafka](../../screenshots/epic-01/us-03/03-version-kafka.png), [bibliothèques](../../screenshots/epic-01/us-03/04-versions-bibliotheques.png).
- Kafka : [lecture](../../screenshots/epic-01/us-03/05-lecture-kafka.png), [JSON](../../screenshots/epic-01/us-03/06-decodage-json-kafka.png). Parquet : [lecture/écriture](../../screenshots/epic-01/us-03/07-lecture-ecriture-parquet.png), [objets MinIO](../../screenshots/epic-01/us-03/08-fichiers-parquet-minio.png).
- Delta : [lecture/écriture](../../screenshots/epic-01/us-03/09-lecture-ecriture-delta.png), [historique](../../screenshots/epic-01/us-03/10-historique-delta.png), [journal MinIO](../../screenshots/epic-01/us-03/11-journal-delta-minio.png).
- Graphes : [degrés GraphFrames](../../screenshots/epic-01/us-03/12-degres-graphframes.png), [motif](../../screenshots/epic-01/us-03/13-motif-appareil-partage.png), [GraphX](../../screenshots/epic-01/us-03/14-algorithmes-graphx.png).

## Réutilisation

- Garder les essais sous `lake/_tests/us03/`, séparés de Bronze/Silver/Gold. GraphX impose des `VertexId` numériques `Long` : associer les identifiants métier à des entiers.
- Le Driver télécharge les JAR puis les transmet aux Executors. `spark.jars.ivy=/home/spark/.ivy2` évite le home système `/nonexistent` ; le dossier doit appartenir à `spark` avant montage du volume, sinon erreurs de permissions/`JAVA_GATEWAY_EXITED`.
- Redémarrer le kernel après modification des dépendances ; arrêter les sessions avec `spark.stop()` pour libérer les quatre cœurs. Ne pas recopier les versions dans les prochains notebooks : réutiliser le fichier central et transmettre les identifiants MinIO.
