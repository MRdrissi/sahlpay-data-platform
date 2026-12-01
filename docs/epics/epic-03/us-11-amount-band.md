# US-11 — Classification des montants : UDF Python vs Spark natif

## Objectif

Enrichir les transactions SahlPay avec une colonne `amount_band`, comparer une implémentation UDF Python aux fonctions natives Spark (`when`, `otherwise`) et mesurer leurs performances.

| Montant (`amount_mad`) | Catégorie |
|---|---|
| < 50 MAD | `micro` |
| 50 à 2 000 MAD inclus | `standard` |
| > 2 000 MAD | `eleve` |
| `NULL` | `NULL` |

## Livrables

- [Module de classification](../../../spark/batch/us11_amount_band.py) : `add_amount_band_udf()` et `add_amount_band_native()`.
- [Tests de classification](../../../spark/batch/tests/test_us11_amount_band.py) : valeurs limites, nulls et conservation des données.
- [Tests d'équivalence](../../../spark/batch/tests/test_us11_equivalence.py) : comparaison sur les fixtures et 50 000 événements Bronze.
- [Script de benchmark](../../../spark/batch/benchmark_us11_amount_band.py) : mesures répétées, médianes et plans physiques.

Les deux fonctions acceptent un DataFrame contenant `amount_mad` (`DecimalType(18,2)`) et retournent un DataFrame enrichi avec `amount_band` (`StringType`, nullable), sans modifier les données sources.

## Utilisation

Avec une SparkSession existante :

```python
from spark.batch.us11_amount_band import (
    add_amount_band_udf,
    add_amount_band_native,
)

df_udf = add_amount_band_udf(transactions)
df_native = add_amount_band_native(transactions)
```

Pour reproduire les tests et le benchmark localement, utiliser Python 3.11, Java 17 et PySpark.

Configurer PowerShell depuis la racine du projet, avec `.venv` activé :

```powershell
$env:JAVA_HOME = "C:\Program Files\Java\jdk-17"
$env:Path = "$env:JAVA_HOME\bin;$env:Path"
$env:PYSPARK_PYTHON = (Resolve-Path ".\.venv\Scripts\python.exe").Path
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:SAHLPAY_BRONZE_PATH = (Resolve-Path ".\data\transactions_history.jsonl").Path
```

Exécuter les validations :

```powershell
python -m unittest discover -s spark/batch/tests -p "test_us11_amount_band.py" -v

python -m unittest discover -s spark/batch/tests -p "test_us11_equivalence.py" -v

python -m spark.batch.benchmark_us11_amount_band
```

## Validation

### Tests fonctionnels

| Vérification | Résultat |
|---|---:|
| Classification et valeurs limites | 4/4 tests |
| Équivalence UDF / natif | 2/2 tests |
| Événements Bronze comparés | 50 000 |
| Divergences | **0** |

Les doublons Bronze sont conservés et les valeurs nulles sont comparées avec `eqNullSafe()`.

### Benchmark

Conditions : Python 3.11.9, Java 17, Spark **3.5.9**, `local[2]`, 50 000 événements, 2 partitions, AQE désactivé, 2 échauffements et 7 mesures par méthode.

L'entrée est mise en cache ; l'action `groupBy("amount_band").count().collect()` matérialise réellement la classification.

| Métrique | UDF Python | Spark natif |
|---|---:|---:|
| Exécutions mesurées | 7 | 7 |
| Médiane | 1,8915 s | 0,1295 s |
| Événements classifiés | 50 000 | 50 000 |

**Spark natif est 14,61 fois plus rapide en médiane**, soit environ 93,2 % de temps en moins dans cet environnement.

Distribution identique : `micro` = 850, `standard` = 19 573, `eleve` = 29 577.

### Plans physiques et captures

**UDF Python :** présence de `BatchEvalPython`, impliquant sérialisation et échanges JVM/Python.

![Plan physique UDF](../../screenshots/epic-03/us-11/01-udf-physical-plan.png)

**Spark natif :** expression `CASE WHEN` dans `Project`, directement visible et optimisable par Catalyst, sans `BatchEvalPython` pour la classification.

![Plan physique natif](../../screenshots/epic-03/us-11/02-native-physical-plan.png)

**Résultats :** médianes, sept mesures et zéro divergence.

![Résultats benchmark](../../screenshots/epic-03/us-11/03-benchmark-results.png)

**Limites :** benchmark local sur Spark 3.5.9, alors que le cluster du projet cible Spark 3.5.7. Les temps excluent le chargement initial et ne représentent pas les performances du cluster distribué.

## Réutilisation

Les US suivantes, notamment US-12, doivent privilégier `add_amount_band_native(df)` pour les enrichissements DataFrame.

Cette fonction est indépendante du chargement Bronze, de MinIO et de la SparkSession. Elle conserve les colonnes existantes et peut être intégrée directement dans les transformations Silver.

L'UDF Python reste disponible à des fins de comparaison et d'expérimentation.