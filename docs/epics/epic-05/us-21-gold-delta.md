# US-21 — Tables Gold Delta Lake et historique

## 1. Objectif

Persister en continu les KPI de l'[US-20](us-20-kpi-windows.md) dans trois
tables Delta Gold sur MinIO, alimentées en streaming depuis le Silver de
l'[US-19](us-19-silver-streaming.md), chacune avec son checkpoint. Exploiter
l'historique Delta : `DESCRIBE HISTORY`, time travel et comparaison de
versions.

```mermaid
flowchart LR
    S[(Silver Parquet US-19)] --> R[readStream.parquet SILVER_CLEAN_SCHEMA]
    R --> T[aggregate_city_tumbling]
    R --> L[aggregate_city_sliding]
    R --> W[aggregate_wallet_sessions]
    T --> G1[(Gold kpi_city_10min)]
    L --> G2[(Gold kpi_city_sliding)]
    W --> G3[(Gold wallet_sessions)]
    G1 & G2 & G3 --> H[DESCRIBE HISTORY / time travel]
```

Les KPI gardent leur watermark de 10 minutes et le mode `append` : une
fenêtre n'est écrite dans Gold qu'une fois close, et n'est jamais modifiée.

## 2. Livrables

| Sous-tâche | Livrable |
|---|---|
| ST-21-01 | [`start_gold_delta_sink()` et chemins Gold](../../../spark/streaming/us21_gold_delta.py), [tests](../../../spark/streaming/tests/test_us21_gold_delta.py) |
| ST-21-02 | [Script d'alimentation](../../../spark/streaming/run_us21_gold.py), [tests](../../../spark/streaming/tests/test_us21_gold_pipeline.py) |
| ST-21-03 | [Historique et time travel](../../../spark/streaming/us21_delta_history.py), [script de consultation](../../../spark/streaming/run_us21_history.py), [tests](../../../spark/streaming/tests/test_us21_delta_history.py) |
| ST-21-04 | [Contrôle Gold = Silver](../../../spark/streaming/run_us21_check.py), exécution réelle et présente documentation |

Tables Gold :

| Table | Fonction US-20 | Données | Checkpoint |
|---|---|---|---|
| `kpi_city_10min` | `aggregate_city_tumbling` | `s3a://lake/gold/kpi_city_10min/` | `s3a://lake/checkpoints/gold_kpi_city_10min/` |
| `kpi_city_sliding` | `aggregate_city_sliding` | `s3a://lake/gold/kpi_city_sliding/` | `s3a://lake/checkpoints/gold_kpi_city_sliding/` |
| `wallet_sessions` | `aggregate_wallet_sessions` | `s3a://lake/gold/wallet_sessions/` | `s3a://lake/checkpoints/gold_wallet_sessions/` |

`start_gold_delta_sink()` écrit en `delta` / `append`, avec un trigger de
30 s par défaut ou `availableNow`. Il refuse :

- un DataFrame non streaming ;
- un checkpoint situé dans la table, ou la table dans le checkpoint ;
- le checkpoint d'une table Gold utilisé pour une autre table, y compris
  une table de test ;
- un checkpoint déjà utilisé par une requête en cours.

## 3. Utilisation

Prérequis : infrastructure démarrée, `kafka-init` en `Exited (0)`
([améliorations](../../improvements.md)). Les scripts lisent les
identifiants MinIO dans l'environnement du conteneur Jupyter.

### Tests

Tables écrites dans un dossier local temporaire, ou sur MinIO sous
`s3a://lake/_tests/us21/<id>/` avec `SAHLPAY_RUN_MINIO_TESTS=1`, puis
supprimées :

```powershell
$tests = "test_us21_gold_delta.py", "test_us21_gold_pipeline.py", "test_us21_delta_history.py"
foreach ($t in $tests) {
  docker compose exec -T `
    -e PYTHONPATH=/home/spark:/opt/spark/python `
    -e SAHLPAY_RUN_MINIO_TESTS=1 `
    jupyter /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false `
    "/home/spark/spark/streaming/tests/$t"
}
```

### Exécution réelle

Les étapes se suivent : le cluster n'a que 4 cœurs.

1. Rejouer une heure d'historique dans Kafka. En mode Kafka, le
   producteur date les événements à l'heure réelle : une fenêtre de
   10 minutes ne serait écrite qu'après 20 à 30 minutes. Le fichier
   rejoué fait avancer le temps des événements en quelques secondes.

   ```powershell
   & .\producer\.venv\Scripts\python.exe -m producer `
       --mode file --n 6000 `
       --start-time "2026-12-19T00:00:00Z" --duration-seconds 3600 `
       --output data\us21_replay.jsonl

   Get-Content data\us21_replay.jsonl | docker compose exec -T kafka `
       /opt/kafka/bin/kafka-console-producer.sh `
       --bootstrap-server kafka:9092 --topic transactions
   ```

2. Alimenter Silver avec [`run_silver_stream.py`](us-19-silver-streaming.md#exécution-réelle)
   (`--duration 120`).

3. Alimenter Gold à partir de tout le Silver présent, puis arrêter :

   ```powershell
   docker compose exec -T `
       -e PYTHONPATH=/home/spark:/opt/spark/python `
       jupyter /opt/spark/bin/spark-submit `
       --master spark://spark-master:7077 `
       --conf spark.driver.host=jupyter `
       --conf spark.ui.showConsoleProgress=false `
       --total-executor-cores 4 --executor-memory 1g `
       /home/spark/spark/streaming/run_us21_gold.py --available-now
   ```

   Sans `--available-now`, le script tourne `--duration` secondes
   (180 par défaut) avec un micro-batch toutes les 30 s.

4. Consulter l'historique, puis contrôler Gold :

   ```powershell
   docker compose exec -T `
       -e PYTHONPATH=/home/spark:/opt/spark/python `
       jupyter /opt/spark/bin/spark-submit `
       --master "local[2]" `
       --conf spark.ui.showConsoleProgress=false `
       /home/spark/spark/streaming/run_us21_history.py --table kpi_city_10min

   docker compose exec -T `
       -e PYTHONPATH=/home/spark:/opt/spark/python `
       jupyter /opt/spark/bin/spark-submit `
       --master "local[2]" `
       --conf spark.ui.showConsoleProgress=false `
       /home/spark/spark/streaming/run_us21_check.py
   ```

## 4. Validation

Exécutions du 19 décembre 2026, Spark 3.5.7, Delta 3.3.2, sur MinIO.

| Suite | Résultat |
|---|---:|
| `test_us21_gold_delta.py` | 9/9 |
| `test_us21_gold_pipeline.py` | 5/5 |
| `test_us21_delta_history.py` | 8/8 |
| **Total US-21** | **22/22** |

Les tests couvrent la création de `_delta_log/`, la reprise d'un
checkpoint (seules les nouvelles données sont ajoutées), les refus de
checkpoint, l'égalité des trois tables Gold avec les KPI attendus de
l'US-20, la croissance des versions, `availableNow`, l'arrêt propre,
`STREAMING UPDATE` avec `epochId` et `queryId`, `versionAsOf`,
`timestampAsOf` et la comparaison de versions.

### Exécution réelle

| Étape | Résultat |
|---|---|
| Kafka → Silver | 6 000 messages lus, 5 880 lignes écrites (doublons et invalides écartés) |
| Silver → Gold | `kpi_city_10min` : 62 lignes · `kpi_city_sliding` : 122 · `wallet_sessions` : 4 229, version 1 chacune |
| `DESCRIBE HISTORY` | v0 `epochId 0`, 0 ligne ; v1 `epochId 1`, 62 lignes ; même `queryId` ; `Append` |
| Time travel | `versionAsOf 0` = 0 ligne, version 1 = 62 lignes, +62 ajoutées, 0 supprimée |
| Contrôle Gold = Silver | 62 fenêtres closes, 62 identiques, 0 retardataire, 0 doublon ; 4 931 lignes et 12 293 921,42 MAD des deux côtés |

La version 0 est vide : le premier micro-batch lit tout le Silver mais
aucune fenêtre n'est encore close ; le micro-batch suivant, sans nouvelle
donnée, fait avancer le watermark et écrit les fenêtres. Les 949 lignes
Silver absentes de Gold appartiennent aux dernières fenêtres, encore
ouvertes.

Captures :
[writer](../../screenshots/epic-05/us-21/01-tests-gold-delta-minio.png) ·
[pipeline](../../screenshots/epic-05/us-21/02-tests-gold-pipeline.png) ·
[historique](../../screenshots/epic-05/us-21/03-tests-delta-history.png) ·
[Silver rejoué](../../screenshots/epic-05/us-21/04-silver-replay.png) ·
[Gold](../../screenshots/epic-05/us-21/05-gold-run.png) ·
[DESCRIBE HISTORY](../../screenshots/epic-05/us-21/06-describe-history.png) ·
[contrôle](../../screenshots/epic-05/us-21/07-controle-gold-silver.png) ·
[`_delta_log` MinIO](../../screenshots/epic-05/us-21/08-minio-delta-log.png)

## 5. Réutilisation

```python
import sys

sys.path.insert(0, "/home/spark")

from spark.streaming.us21_gold_delta import GOLD_KPI_CITY_10MIN
from spark.streaming.us21_delta_history import (
    compare_versions,
    describe_history,
    read_at,
    read_version,
)

path = GOLD_KPI_CITY_10MIN.path
describe_history(spark, path).show(truncate=False)
read_version(spark, path, 0).count()
compare_versions(spark, path, 0, 1).added.show()
```

Points d'attention :

- Le checkpoint et le Silver sont propres à chaque MinIO, donc à chaque
  poste. Au premier lancement de `run_silver_stream.py`, la lecture Kafka
  part de `latest` : les messages publiés avant sont ignorés. Publier
  après ce premier lancement.
- `timestampAsOf` renvoie la dernière version validée à ou avant la date.
  Une date antérieure à la première version ou postérieure au dernier
  commit est refusée ; la dernière version se lit avec `versionAsOf`.
  `DESCRIBE HISTORY` donne l'heure des commits à la seconde.
- Delta crée une version à chaque micro-batch, même vide.
- Un checkpoint n'est jamais partagé ni supprimé : il porte les offsets,
  l'état des fenêtres et le `queryId` utilisé par Delta pour ne pas
  réécrire un micro-batch ([US-22](https://mouadfekkak2002-1793825694478.atlassian.net/browse/SBD-29)).
- Fixer `spark.sql.shuffle.partitions` avant le premier démarrage : la
  valeur est ensuite figée dans chaque checkpoint.
