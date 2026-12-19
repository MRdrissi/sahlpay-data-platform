# US-22 — Tolérance aux pannes et conditions de l'exactly-once

## 1. Objectif

Démontrer par des tests reproductibles que les requêtes Silver
([US-19](us-19-silver-streaming.md)) et Gold ([US-21](us-21-gold-delta.md))
reprennent après un arrêt normal ou brutal sans perte ni doublon, en
s'appuyant sur les offsets Kafka et les checkpoints ; puis établir les
conditions exactes de l'exactly-once et les cas qui la cassent, chacun
relié à un test. La théorie des micro-batches est celle de
l'[US-18](../epic-04/us-18-structured-streaming.md) ; le harnais reprend le
modèle de l'[US-16](../epic-04/us-16-bronze-streaming.md).

```mermaid
flowchart LR
    K[(Kafka rejouable)] --> Q[Requête Spark]
    Q --> S[(Sink idempotent)]
    Q --- C[Checkpoint : offsets/N avant, commits/N après, state/]
    C -. reprise .-> Q
```

Un micro-batch écrit `offsets/N` avant son traitement et `commits/N`
après l'écriture dans le sink. Une panne entre les deux laisse un lot
planifié non commité : à la reprise, il est rejoué avec les mêmes offsets
et le sink ne le valide qu'une fois.

## 2. Livrables

| Sous-tâche | Livrable |
|---|---|
| ST-22-01 | [Harnais](../../../spark/streaming/tests/fault_tolerance.py), [autocontrôle sur Bronze](../../../spark/streaming/tests/test_us22_harness.py) |
| ST-22-02 | [Reprise Silver](../../../spark/streaming/tests/test_us22_silver_recovery.py) |
| ST-22-03 | [Reprise Gold Delta](../../../spark/streaming/tests/test_us22_gold_recovery.py) |
| ST-22-04 | [Cas limites](../../../spark/streaming/tests/test_us22_exactly_once_limits.py) et présente documentation |

Le harnais fournit :

| Fonction | Rôle |
|---|---|
| `create_topic()`, `publish()`, `end_offsets()` | Topic Kafka isolé `sahlpay-us22-<nom>-<id>` (1 partition), vagues déterministes |
| `path()` | Chemins isolés sous `s3a://lake/_tests/us22/<id>/` |
| `offset_batches()`, `commit_batches()`, `uncommitted_batches()` | Lecture de `offsets/` et `commits/` |
| `kafka_offsets()`, `source_start()` | Contenu de `offsets/N` et de `sources/0/0` |
| `with_crash_switch()`, `arm_crash()`, `disarm_crash()`, `run_until_crash()` | Panne injectée pendant un micro-batch |
| `cleanup()` | Arrêt des requêtes, suppression du topic et des chemins |

La panne injectée est un filtre ajouté à la requête : tant qu'un fichier
« crash » existe, il lève une exception dans la tâche. Le micro-batch
échoue après `offsets/N` et avant `commits/N`. Le filtre garde toutes les
lignes quand le fichier est absent : la requête est identique avant et
après la panne.

## 3. Utilisation

Prérequis : infrastructure démarrée, `kafka-init` en `Exited (0)`. Les
tests créent et suppriment leurs propres topics et chemins ; ils ne
touchent ni au topic `transactions` ni aux tables de production.

```powershell
$tests = "test_us22_harness.py", "test_us22_silver_recovery.py", "test_us22_gold_recovery.py", "test_us22_exactly_once_limits.py"
foreach ($t in $tests) {
  Write-Output "=== $t"
  docker compose exec -T `
    -e PYTHONPATH=/home/spark:/opt/spark/python `
    -e SAHLPAY_RUN_MINIO_TESTS=1 `
    jupyter /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false `
    "/home/spark/spark/streaming/tests/$t" 2>&1 | Select-String "^Ran |^OK|^FAILED"
}
```

Les traces `RuntimeError: Injected failure (ST-22 crash switch)`,
`StateSchemaNotCompatible` et `Some data may have been lost` sont
attendues : elles viennent des pannes et des refus provoqués.

## 4. Validation

Exécution du 19 décembre 2026, Spark 3.5.7, Delta 3.3.2, Kafka 3.9.1.

| Suite | Résultat |
|---|---:|
| `test_us22_harness.py` | 4/4 |
| `test_us22_silver_recovery.py` | 4/4 |
| `test_us22_gold_recovery.py` | 3/3 |
| `test_us22_exactly_once_limits.py` | 7/7 |
| **Total US-22** | **18/18** |

### Reprise

| Scénario | Résultat |
|---|---|
| Bronze, panne pendant un lot | `offsets [0, 1]`, `commits [0]` ; après reprise, lot 1 rejoué avec les mêmes offsets, 8 lignes, 8 distinctes |
| Silver, arrêt normal | Lots commités inchangés, reprise depuis les derniers offsets commités, 8 couples `(tx_id, status)` |
| Silver, panne pendant un lot | Lot absent de `_spark_metadata` après la panne, présent une fois après la reprise |
| Silver, `startingOffsets=latest` à la reprise | Ignoré : la vague publiée pendant l'arrêt n'est pas perdue |
| Silver, doublons Kafka republiés autour d'une panne | Aucun doublon : l'état de déduplication (`state/`) est restauré |
| Gold, panne pendant le calcul | Les trois tables égales à une exécution sans panne |
| Gold, panne après le commit Delta (`commits/N` supprimé) | Lot rejoué par Spark, ignoré par Delta : aucune ligne ni version nouvelle |
| Gold, `_delta_log` | Chaque commit porte `txn.appId` = `queryId` et `txn.version` = `epochId` ; aucun `epochId` en double |

### Conditions de l'exactly-once

| Condition | Mécanisme | Preuve |
|---|---|---|
| Source rejouable | Kafka conserve les messages ; un lot est relu depuis ses offsets | Silver et Bronze : lot rejoué avec les mêmes offsets |
| Checkpoint conservé | `offsets/`, `commits/`, `state/`, `sources/` ; `startingOffsets` ignoré à la reprise | `test_starting_offsets_ignored_on_restart` |
| Sink idempotent | Parquet : `_spark_metadata` ; Delta : `txn(appId, version)` | `test_crash_during_batch_then_restart`, `test_crash_after_delta_commit_is_not_written_twice`, `test_txn_identifies_query_and_epoch` |
| Requête déterministe et inchangée | Même plan, mêmes clés d'état, même `spark.sql.shuffle.partitions` | Interrupteur de panne neutre ; `test_incompatible_query_change_is_rejected` |

### Cas qui cassent l'exactly-once

| Cas | Effet mesuré | Test |
|---|---|---|
| Checkpoint supprimé, reprise `earliest` | Doublons : 13 lignes au lieu de 8 (nouveau `queryId`, Delta ne reconnaît pas les lots) | `test_deleted_checkpoint_with_earliest_duplicates` |
| Checkpoint supprimé, reprise `latest` | Perte de la vague publiée pendant l'arrêt | `test_deleted_checkpoint_with_latest_loses_data` |
| Rétention Kafka dépassée, `failOnDataLoss=true` | La requête s'arrête : « Some data may have been lost » | `test_retention_exceeded_stops_the_query` |
| Rétention Kafka dépassée, `failOnDataLoss=false` | La requête continue, 2 événements perdus sans erreur | `test_retention_exceeded_without_fail_on_data_loss_loses` |
| Modification incompatible de la requête | Refus : `StateSchemaNotCompatible` | `test_incompatible_query_change_is_rejected` |
| `foreachBatch` non idempotent | Lot rejoué écrit deux fois : 10 lignes au lieu de 5 | `test_naive_foreach_batch_writes_replayed_batch_twice` |
| `foreachBatch` avec `txnAppId` / `txnVersion` | Lot rejoué ignoré : 5 lignes | `test_idempotent_foreach_batch_writes_replayed_batch_once` |
| Sink `console` | Même principe que `foreachBatch` naïf : un lot rejoué est réaffiché ; réservé à l'observation | — |

Captures :
[harnais](../../screenshots/epic-05/us-22/01-tests-harnais.png) ·
[reprise Silver](../../screenshots/epic-05/us-22/02-tests-reprise-silver.png) ·
[reprise Gold](../../screenshots/epic-05/us-22/03-tests-reprise-gold.png) ·
[validation finale](../../screenshots/epic-05/us-22/04-validation-finale.png)

## 5. Réutilisation

```python
from spark.streaming.tests.fault_tolerance import (
    Harness,
    build_test_spark,
    with_crash_switch,
)

spark = build_test_spark("Mon-Test")
harness = Harness(spark, "mon-test")
harness.create_topic()
harness.publish(events)                    # vague déterministe

query = start(with_crash_switch(stream, harness.crash_switch))
harness.arm_crash()                        # prochain lot en échec
harness.run_until_crash(query)
harness.uncommitted_batches(checkpoint)    # lot planifié non commité
harness.disarm_crash()
harness.cleanup()
```

Règles d'exploitation :

- Ne jamais supprimer, partager ni réutiliser un checkpoint pour une autre
  requête ; en cas de changement incompatible de la requête, prévoir un
  nouveau checkpoint et une stratégie de reprise explicite.
- Garder `failOnDataLoss=true` et une rétention Kafka supérieure à la
  durée d'arrêt maximale envisagée.
- Dans un `foreachBatch`, rendre l'écriture idempotente avec le `batchId`
  (`txnAppId` + `txnVersion` pour Delta).
- Fixer `spark.sql.shuffle.partitions` avant le premier démarrage d'une
  requête avec état.
- L'injection de panne suppose le mode `local[N]` : les tâches voient le
  disque du driver.
