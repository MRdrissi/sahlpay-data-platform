# US-10 — Agrégations DataFrames, Spark SQL et jointure commerciale

## Objectif

Reproduire les analyses RDD d'US-07 avec DataFrames et Spark SQL,
puis enrichir les paiements P2M avec le référentiel des commerçants
pour calculer les encaissements par catégorie et ville.

## Livrables

| Module | Responsabilité |
|---|---|
| [`dataframe_analytics.py`](../../../spark/batch/dataframe_analytics.py) | Filtres, agrégations par ville et Top 5 |
| [`sql_analytics.py`](../../../spark/batch/sql_analytics.py) | Analyses équivalentes avec Spark SQL |
| [`merchant_analytics.py`](../../../spark/batch/merchant_analytics.py) | Jointure P2M et encaissements |
| [Tests](../../../spark/batch/tests/) | Validation fonctionnelle et distribuée |

Règles métier :

- Conservation des événements Bronze, doublons compris.
- Filtres optionnels par type, statut et ville, combinés par ET.
- Montants décimaux et moyennes arrondies au centime (HALF_UP).
- Agrégations par ville sans tri imposé, pour les benchmarks US-13.
- Top 5 des paiements P2M COMPLETED, par montant décroissant
  puis identifiant croissant.
- LEFT JOIN sur `payee_id = merchant_id`, réservé aux P2M.
- Les commerçants non retrouvés restent identifiables et sont
  exclus des encaissements.
- Les encaissements utilisent la ville du commerçant et non
  celle de la transaction.

## Utilisation

Préparer l'historique Bronze selon [US-06](../epic-02/us-06-bronze-history.md)
et le référentiel selon [US-09](us-09-dataframe-loading.md).

Depuis PowerShell, à la racine du projet :

```powershell
docker compose up -d minio spark-master spark-worker-1 spark-worker-2 jupyter

docker compose exec -T -u root jupyter rm -rf /tmp/batch
docker compose cp .\spark\batch jupyter:/tmp
```

Dans Jupyter, avec une SparkSession configurée pour MinIO :

```python
import sys

sys.path.insert(0, "/tmp/batch")

from dataframe_loader import load_transactions, load_merchants
import dataframe_analytics as df_api
import sql_analytics as sql_api
import merchant_analytics as merchant_api

transactions = load_transactions(spark)
merchants = load_merchants(spark)

# DataFrames
df_api.summarize_by_city(transactions).show()
df_api.top_five_merchants(transactions).show()

# Spark SQL
sql_api.register_transactions_view(transactions)
sql_api.summarize_by_city(spark).show()
sql_api.top_five_merchants(spark).show()

# Merchant enrichment
enriched = merchant_api.enrich_p2m_transactions(
    transactions, merchants
)

merchant_api.summarize_revenue_by_category(enriched).show()
merchant_api.summarize_revenue_by_city(enriched).show()
```

## Validation

Tests exécutés le 1er décembre 2026 avec Spark 3.5.7.

| Suite | Résultat |
|---|---:|
| `test_merchant_analytics.py` | 8/8 |
| `test_dataframe_analytics.py` | 9/9 |
| `test_sql_analytics.py` | 10/10 |
| `test_analytics_integration.py` | 6/6 |
| **Total US-10** | **33/33** |

### Tests fonctionnels

```powershell
$modules = "/tmp/batch/dataframe_loader.py,/tmp/batch/dataframe_analytics.py,/tmp/batch/sql_analytics.py,/tmp/batch/merchant_analytics.py,/tmp/batch/us07_rdd.py"

foreach ($test in @("test_merchant_analytics.py", "test_dataframe_analytics.py", "test_sql_analytics.py")) {
    docker compose exec -T jupyter /opt/spark/bin/spark-submit `
      --master "local[2]" `
      --conf spark.ui.showConsoleProgress=false `
      --py-files $modules "/tmp/batch/tests/$test"

    if ($LASTEXITCODE -ne 0) { throw "Test failed: $test" }
}
```

### Validation distribuée

Fermer les autres sessions Spark avant l'exécution.

```powershell
docker compose exec -T jupyter /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 `
  --conf spark.driver.host=jupyter `
  --conf spark.ui.showConsoleProgress=false `
  --executor-cores 2 --total-executor-cores 4 `
  --executor-memory 1g `
  --py-files $modules `
  /tmp/batch/tests/test_analytics_integration.py
```

Les trois approches produisent des agrégations et classements identiques.

| Périmètre | RDD | DataFrames | SQL |
|---|---:|---:|---:|
| Tous les événements | 50 000 | 50 000 | 50 000 |
| COMPLETED | 29 209 | 29 209 | 29 209 |
| P2M COMPLETED Marrakech | 1 919 | 1 919 | 1 919 |

Pour P2M COMPLETED Marrakech : total de 4 755 142,96 MAD
et moyenne de 2 477,93 MAD.

| Rang | Commerçant | Total (MAD) |
|---:|---|---:|
| 1 | M-018 | 218 217,62 |
| 2 | M-099 | 212 676,91 |
| 3 | M-202 | 210 883,27 |
| 4 | M-130 | 205 252,84 |
| 5 | M-223 | 204 149,16 |

### Jointure commerciale

| Indicateur | Résultat |
|---|---:|
| Commerçants uniques | 300 |
| Événements P2M avant jointure | 32 123 |
| Événements P2M après jointure | 32 123 |
| Événements sans correspondance | 0 |
| Événements P2M COMPLETED | 18 560 |
| Encaissements Bronze (MAD) | 46 505 601,51 |

Les montants agrégés par catégorie et par ville correspondent
exactement à la référence SQL indépendante et au total des
paiements P2M COMPLETED.

Les encaissements incluent les doublons Bronze : ils ne constituent
pas encore des indicateurs financiers dédupliqués.

### Captures

[Exécution distribuée](../../screenshots/epic-03/us-10/01-distributed-execution.png) ·
[Équivalence des agrégations](../../screenshots/epic-03/us-10/02-aggregation-equivalence.png) ·
[Top 5](../../screenshots/epic-03/us-10/03-top-five-equivalence.png) ·
[Encaissements](../../screenshots/epic-03/us-10/04-merchant-revenue.png) ·
[Tests d'intégration](../../screenshots/epic-03/us-10/05-integration-tests.png)

## Réutilisation

US-13 réutilise les fonctions DataFrames et SQL pour analyser
les plans Catalyst et comparer les performances avec les RDD.

Les fonctions retournent des DataFrames sans déclencher d'action.
L'appelant reste responsable du cache, de la matérialisation
(`collect`, `count`, `show`) et des mesures de performance.

Pour Spark SQL, enregistrer les vues avant le chronométrage.

