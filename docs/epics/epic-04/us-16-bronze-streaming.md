# US-16 — Persistance Bronze JSON et checkpoint dédié

## 1. Objectif

Persister les transactions Kafka dans MinIO, en JSON et en mode append,
avec un checkpoint distinct et durable. Le pipeline réutilise la source
[US-14](us-14-kafka-streaming.md), le parser officiel
[US-15](us-15-json-streaming.md) et le contrat
[TRANSACTION_SCHEMA](../../../spark/batch/dataframe_loader.py).

Aucun filtrage métier, watermark ou dédoublonnage n'est appliqué.
Les dix champs sont conservés, y compris les valeurs nulles.
`amount_mad` est un `decimal(18,2)` ; `event_time` est un timestamp UTC
au format `yyyy-MM-dd'T'HH:mm:ssXXX`.

## 2. Livrables

| Sous-tâche | Livrable |
|---|---|
| ST-16-01 | [Sink JSON réutilisable](../../../spark/streaming/us16_bronze_sink.py), [tests déterministes](../../../spark/streaming/tests/test_us16_bronze_sink.py) |
| ST-16-02 | Checkpoint dédié et [test MinIO opt-in](../../../spark/streaming/tests/test_us16_checkpoint_minio.py) |
| ST-16-03 | [Test Kafka → parser US-15 → Bronze](../../../spark/streaming/tests/test_us16_kafka_to_bronze.py), preuves et présente documentation |

Configuration d'exploitation du sink :

| Paramètre | Valeur par défaut |
|---|---|
| `destination_path` | `s3a://lake/bronze/transactions_raw/` |
| `checkpoint_path` | `s3a://lake/checkpoints/bronze_transactions/` |
| Format / mode | JSON / append |
| `ignoreNullFields` | `false` |
| `available_now` | `False` |

Le sink refuse un DataFrame batch et refuse une destination personnalisée
associée au checkpoint d'exploitation par défaut.

## 3. Utilisation

### Préparer l'environnement

Depuis `C:\sahlpay-data-platform`, sur `epic/04-structured-streaming` :

```powershell
git status
git remote -v
git fetch origin
git pull --ff-only origin epic/04-structured-streaming

docker compose up -d minio kafka kafka-init jupyter
docker compose ps -a
docker compose logs kafka-init
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
    --bootstrap-server kafka:9092 --describe --topic transactions
```

Prérequis vérifiés le 3 décembre 2026 :

- Dépôt personnel `MRdrissi/sahlpay-data-platform`, synchronisé de `e1fe6a9`
  à `8873e03` en avance rapide avant toute modification.
- Parser `spark.streaming.json_parser.parse_transactions(kafka_df)` disponible :
  implémentation `c042ae2` et validation US-15 `8873e03`.
- Kafka 3.9.1, topic `transactions` à 3 partitions et RF1 ;
  création automatique désactivée ; `kafka-init` terminé `Exited (0)`.
- MinIO et Jupyter actifs ; Spark 3.5.7 exécuté dans Jupyter en `local[2]`.
- Bind mount `./spark:/home/spark/spark` : les sources sont directement visibles,
  sans `docker compose cp`.
- Configuration S3A existante dans
  [spark-defaults.conf](../../../infrastructure/spark/spark-defaults.conf) ;
  identifiants lus dans les variables `MINIO_ROOT_USER` et
  `MINIO_ROOT_PASSWORD` du conteneur, jamais affichés.
- `PYTHONPATH` conserve `/home/spark` et `/opt/spark/python`.

### Exécuter le test Kafka–Bronze

Le test est désactivé par défaut. Créer explicitement un topic unique vide,
à **1 partition et RF1**, puis activer le test. Le même UUID détermine
les destinations `s3a://lake/tests/us-16/<uuid>/data/` et
`s3a://lake/tests/us-16/<uuid>/checkpoint/`.

```powershell
$runId = [guid]::NewGuid().ToString("N")
$topic = "sahlpay-us16-test-$runId"

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
    --bootstrap-server kafka:9092 --create --topic $topic `
    --partitions 1 --replication-factor 1
if ($LASTEXITCODE -ne 0) { throw "Creation du topic de test impossible" }

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
    --bootstrap-server kafka:9092 --describe --topic $topic
if ($LASTEXITCODE -ne 0) { throw "Verification du topic impossible" }

docker compose exec -T `
    -e PYTHONPATH=/home/spark:/opt/spark/python `
    -e SAHLPAY_RUN_KAFKA_TESTS=1 `
    -e "SAHLPAY_US16_RUN_ID=$runId" `
    jupyter /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false `
    /home/spark/spark/streaming/tests/test_us16_kafka_to_bronze.py
if ($LASTEXITCODE -ne 0) { throw "Validation Kafka-Bronze en echec" }
```

Ne pas réutiliser un UUID après une tentative : le test refuse un préfixe
MinIO existant et exige un topic vide conforme. Les topics et objets sont
conservés comme preuves, même en cas d'échec. Les chemins d'exploitation
ne sont ni lus ni écrits par ce test. Aucun producteur externe ne doit
publier sur le topic de test.

Le test publie les messages déterministes avec le connecteur Kafka batch
de Spark (`acks=all`, producteur idempotent), puis appelle les trois
composants officiels sans les modifier :

```text
read_kafka_stream(..., topic=topic_test, starting_offsets="earliest")
    → parse_transactions(kafka_df)
    → start_bronze_sink(..., available_now=True,
                       destination_path=data_test,
                       checkpoint_path=checkpoint_test)
```

### Non-régression

Les quatre suites ont été exécutées séquentiellement. Le dernier chemin
de `PYTHONPATH` permet l'import historique `from kafka_source import ...`
du test US-14, tout en conservant les chemins du projet et de PySpark.

```powershell
$tests = @(
    "test_kafka_source",
    "test_json_parser",
    "test_console_sink",
    "test_us16_bronze_sink"
)
foreach ($test in $tests) {
    docker compose exec -T `
        -e PYTHONPATH=/home/spark:/opt/spark/python:/home/spark/spark/streaming `
        jupyter /opt/spark/bin/spark-submit `
        --master "local[2]" `
        --conf spark.ui.showConsoleProgress=false `
        "/home/spark/spark/streaming/tests/$test.py"
    if ($LASTEXITCODE -ne 0) { throw "Echec de $test" }
}
```

Le test ST-16-02 reste reproductible séparément avec
`SAHLPAY_RUN_MINIO_TESTS=1` :

```powershell
docker compose exec -T `
    -e PYTHONPATH=/home/spark:/opt/spark/python `
    -e SAHLPAY_RUN_MINIO_TESTS=1 `
    jupyter /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false `
    /home/spark/spark/streaming/tests/test_us16_checkpoint_minio.py
```

Cette dernière commande n'a pas été relancée pour les captures ST-16-03.

## 4. Validation

### Lot contrôlé et assertions

| Phase | Publication | Résultat vérifié après arrêt normal |
|---|---|---|
| Vague 1 | TX-001, TX-002, TX-003 | Kafka = Bronze = 3 ; batch 0 ; offsets [0, 3) |
| Vague 2 | TX-004, doublon exact de TX-001, TX-005 daté du 1er janvier 2025 | Kafka = Bronze = 6 ; batch 1 ; offsets [3, 6) |

La deuxième vague est publiée après l'arrêt propre et la relecture de la
première. TX-005 est donc ancien en temps événementiel et arrive après
les trois premiers messages. TX-002 vérifie la conversion d'un décalage
`+01:00` vers UTC ; TX-003 contient des champs explicitement nuls.

Les assertions comparent les multiensembles des **dix valeurs** avec
`Counter` : fixtures, messages Kafka réellement relus, JSON physiques
et lignes relues avec `TRANSACTION_SCHEMA`. Les montants sont comparés
en `Decimal` et les timestamps en secondes UTC. Les doublons comptent
dans les effectifs ; l'ordre des lignes n'est pas imposé.

Le test vérifie également :

- Kafka : une partition, offsets contigus de 0 à 5, aucun message inattendu.
- JSON : dix clés physiques par ligne, y compris les clés à valeur nulle ;
  nouveaux fichiers non vides à la seconde vague et fichiers initiaux conservés.
- Progression : deux batchs distincts avec trois entrées chacun.
- Reprise : même `query.id`, `runId` différents, arrêt normal des deux requêtes.
- Checkpoint : mêmes identifiants dans `offsets/` et `commits/` ;
  offsets finaux persistés 3 et 6 ; `metadata.id` égal au `query.id`.
- Premier batch : `startOffset` vaut `null` dans la progression Spark ;
  l'offset initial 0 est vérifié dans `sources/0/0`.

### Résultats mesurés le 3 décembre 2026

Exécution de référence : `c62c07d6437f41ac9c6f0b6251f29619`.

```text
Topic      : sahlpay-us16-test-c62c07d6437f41ac9c6f0b6251f29619
Data       : s3a://lake/tests/us-16/c62c07d6437f41ac9c6f0b6251f29619/data/
Checkpoint : s3a://lake/tests/us-16/c62c07d6437f41ac9c6f0b6251f29619/checkpoint/
Query ID   : 5446ab91-db2d-474c-9028-c2b441ba05c3
```

| Indicateur | Mesure |
|---|---:|
| Messages Kafka / lignes Bronze | 6 / 6 |
| Identifiants distincts | 5 |
| Occurrences TX-001 | 2 |
| Événement tardif TX-005 | 1 |
| Champs physiques JSON | 10 |
| Micro-batches non vides | 2 × 3 lignes |
| Offsets / commits | 0, 1 / 0, 1 |
| Manquants / inattendus | 0 / 0 |
| Requêtes terminées normalement | 2 / 2 |

| Fichier JSON réel | Taille |
|---|---:|
| `part-00000-4d0fc95a-b798-46eb-b6b2-91c8e2e094e4-c000.json` | 606 octets |
| `part-00000-6447e671-409e-4b93-8bd0-70314bf06704-c000.json` | 611 octets |

| Suite exécutée | Résultat | Durée unittest |
|---|---:|---:|
| Kafka → Bronze ST-16-03 | 1/1 | 54,075 s |
| Source Kafka US-14 | 5/5 | 18,942 s |
| Parser officiel US-15 | 10/10 | 30,613 s |
| Console Sink US-15 | 4/4 | 20,315 s |
| Sink Bronze US-16 | 5/5 | 16,857 s |
| **Total** | **25/25** | |

Le corps du test d'intégration a duré 31,245 s ; les 54,075 s incluent
l'initialisation et l'arrêt de Spark. Ces durées ne constituent pas un
benchmark de débit. Le lancement sans opt-in a bien produit
`OK (skipped=1)`, sans démarrer Spark ni publier de données.

Une première tentative (`0a3b2674c0494e42989481dbb3365ac5`) a échoué sur
l'assertion du `startOffset` initial nul, après le premier batch. Le test
a été corrigé pour consulter l'offset persistant, puis entièrement
réexécuté avec l'UUID de référence ci-dessus. Les objets de cette
tentative sont conservés ; elle ne compte pas parmi les validations réussies.

### Résultats antérieurs conservés

Résultats transmis au point de reprise, non remesurés pour fabriquer des
captures :

- ST-16-01 (`daed7a8`) : 4/4 tests, 23,655 s.
- ST-16-02 (`e1fe6a9`) : 5/5 tests locaux, 32,966 s ; intégration MinIO
  1/1, 32,702 s ; 4 transactions ; offsets/commits 0 et 1 ;
  requête terminée. Run conservé :
  `a938b435faa14f92b0d87ac1c84fe0b6`.

### Preuves

Les captures suivantes existent dans le dépôt :

- [01 — Sink Bronze, validation ST-16-01](../../screenshots/epic-04/us-16/01-bronze-sink-tests.png).
- [02 — Journal réel du test Kafka → Bronze réussi](../../screenshots/epic-04/us-16/02-kafka-to-bronze-validation.png).
- [03 — Fichiers JSON dans la console MinIO](../../screenshots/epic-04/us-16/03-minio-bronze-json-files.png).
- [04 — Checkpoint dans la console MinIO](../../screenshots/epic-04/us-16/04-minio-bronze-checkpoint.png).

La capture 02 montre le journal d'exécution dans un éditeur ; les captures
03 et 04 montrent la console MinIO réelle. Les fichiers numériques des
offsets et commits sont contrôlés par les assertions du test.

### Limites

Cette validation utilise Spark `local[2]` dans Jupyter avec de vrais
services Kafka et MinIO ; elle ne démontre pas une exécution distribuée.
Elle couvre une reprise après arrêt normal, pas une panne brutale ni
une garantie exactly-once en situation de panne. Le connecteur Kafka
batch peut réémettre en cas de reprise de tâche ; les assertions
d'effectifs détectent toute occurrence supplémentaire sur ce lot.

Des `ResourceWarning: unclosed socket` Python/PySpark sont apparus
sans échec des tests. L'erreur JSON volontaire du test US-15 est attendue
et vérifie `FAILFAST`. Aucun module existant de l'US-14 ou de l'US-15
n'a été modifié. Les chemins de données et checkpoint d'exploitation
n'ont pas été utilisés par les tests.

## 5. Réutilisation

Avec une SparkSession configurée pour S3A et UTC, le pipeline se compose
ainsi (exemple d'exploitation, non exécuté pendant cette validation) :

```python
from spark.streaming.kafka_source import read_kafka_stream
from spark.streaming.json_parser import parse_transactions
from spark.streaming.us16_bronze_sink import start_bronze_sink

transactions = parse_transactions(read_kafka_stream(spark))
query = start_bronze_sink(transactions)
# Observer query.recentProgress ; terminer proprement avec query.stop().
```

`read_kafka_stream` démarre par défaut à `latest`. Le test utilise
`earliest` pour son nouveau topic ; lors de la reprise, Spark utilise
les offsets du checkpoint. Conserver ensemble source, destination et
checkpoint, et fournir systématiquement des chemins isolés pour les tests.
Le checkpoint est distinct des JSON et du répertoire `_spark_metadata`
créé par le file sink dans la destination.

Références officielles :
[connecteur Kafka Spark 3.5.7](https://spark.apache.org/docs/3.5.7/structured-streaming-kafka-integration.html)
et [Structured Streaming Spark 3.5.7](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html).

[Conventions de documentation](../../conventions/docu.md) ·
[Retour au projet](../../../README.md)
