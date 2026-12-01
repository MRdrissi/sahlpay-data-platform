# US-09 — Chargement des données en DataFrames

## Objectif

Charger les transactions Bronze et le référentiel des commerçants en DataFrames Spark avec des schémas explicites et des fonctions réutilisables.

## Livrables

- [`dataframe_loader.py`](../../../spark/batch/dataframe_loader.py) : `load_transactions()`, `load_merchants()` et schémas `StructType`.
- [Fixtures communes](../../../spark/batch/tests/fixtures/dataframes/README.md).
- [Tests fonctionnels et d'intégration](../../../spark/batch/tests/).

| Source | Chemin S3A |
|---|---|
| Transactions | `s3a://lake/bronze/history/transactions_history.jsonl` |
| Commerçants | `s3a://lake/bronze/reference/merchants.json` |

Les montants utilisent `DecimalType(18, 2)`, les dates `TimestampType` en UTC, les coordonnées `DoubleType` et les autres champs `StringType`.

La lecture utilise `FAILFAST`, sans filtrage métier ni déduplication. Toutes les colonnes sont nullable.

## Utilisation

Préparer l'infrastructure et l'historique selon l'[US-06](../epic-02/us-06-bronze-history.md#utilisation).

Transférer le référentiel utilisé lors de la génération des transactions, avec l'alias MinIO `local` configuré :

```powershell
docker compose cp data/merchants.json minio:/tmp/merchants.json
docker compose exec minio mc cp /tmp/merchants.json local/lake/bronze/reference/merchants.json
```

Préparer les modules dans Jupyter :

```powershell
docker compose exec -T -u root jupyter rm -rf /tmp/batch
docker compose cp .\spark\batch jupyter:/tmp
```

Dans Jupyter, avec une SparkSession configurée pour le cluster et MinIO :

```python
import sys

sys.path.insert(0, "/tmp/batch")

from dataframe_loader import load_transactions, load_merchants

transactions = load_transactions(spark)
merchants = load_merchants(spark)
```

La configuration de la SparkSession est disponible dans les tests d'intégration.

Pour travailler sans MinIO, utiliser une session `local[2]` et les chemins des [fixtures](../../../spark/batch/tests/fixtures/dataframes/README.md) comme second argument des fonctions.

## Validation

Tests exécutés le 1er décembre 2026 avec Spark 3.5.7.

| Suite | Résultat |
|---|---:|
| `test_dataframe_fixtures.py` | 9/9 |
| `test_bronze_transactions.py` | 3/3 |
| `test_bronze_merchants.py` | 4/4 |
| **Total** | **16/16** |

| Indicateur | Résultat |
|---|---:|
| Transactions brutes | 50 000 |
| Identifiants distincts | 49 000 |
| Doublons conservés `(tx_id, status)` | 1 000 |
| Commerçants uniques | 300 |
| Villes / catégories | 10 / 6 |
| Valeurs nulles inattendues | 0 |
| Coordonnées invalides | 0 |

Tests locaux :

```powershell
docker compose exec -T jupyter /opt/spark/bin/spark-submit `
  --master "local[2]" `
  --py-files /tmp/batch/dataframe_loader.py `
  /tmp/batch/tests/test_dataframe_fixtures.py
```

Tests distribués, après libération des ressources Spark :

```powershell
foreach ($test in @("test_bronze_transactions.py", "test_bronze_merchants.py")) {
    docker compose exec -T jupyter /opt/spark/bin/spark-submit `
      --master spark://spark-master:7077 `
      --conf spark.driver.host=jupyter `
      --executor-cores 2 --total-executor-cores 4 `
      --py-files /tmp/batch/dataframe_loader.py `
      "/tmp/batch/tests/$test"
    if ($LASTEXITCODE -ne 0) { throw "Échec : $test" }
}
```

## Réutilisation

Les US suivantes doivent réutiliser `dataframe_loader.py` et les fixtures communes.

Pour les jointures P2M, utiliser `transactions.payee_id = merchants.merchant_id`.

Le nettoyage, l'enrichissement, la validation métier, le cache et le partitionnement restent à la charge des traitements consommateurs.