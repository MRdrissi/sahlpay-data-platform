# DataFrame Test Fixtures

Jeux de données déterministes communs pour tester les traitements Spark DataFrames et SQL indépendamment de MinIO.

## Jeux de données

| Fichier | Lignes | Contenu |
|---|---:|---|
| `transactions.jsonl` | 12 | Transactions P2M/P2P, cinq statuts, doublon et montants limites |
| `merchants.json` | 4 | Référentiel JSON multiligne des commerçants |
| `invalid_transactions.jsonl` | 3 | Montant null, montant zéro et statut invalide |

## Utilisation

Utiliser les schémas définis dans [`dataframe_loader.py`](../../../dataframe_loader.py) avec une SparkSession en mode local (`local[2]`).

- Transactions : lecture JSONL avec `TRANSACTION_SCHEMA`, `TIMESTAMP_FORMAT` et fuseau UTC.
- Commerçants : lecture JSON avec `MERCHANT_SCHEMA` et `multiLine=True`.
- Nettoyage : combiner les transactions principales et invalides avec `unionByName`.

## Résultats de référence

### Transactions principales

- 12 événements, 10 identifiants distincts.
- 11 événements après déduplication par `(tx_id, status)`.
- 8 événements COMPLETED.
- `M-999` : bénéficiaire absent du référentiel.
- `M-004` : commerçant sans transaction.

### Agrégations COMPLETED (doublon inclus)

| Ville | Nombre | Total MAD | Moyenne MAD |
|---|---:|---:|---:|
| Rabat | 5 | 2250.00 | 450.00 |
| Casablanca | 2 | 2050.00 | 1025.00 |
| Fes | 1 | 1999.99 | 1999.99 |
| **Total** | **8** | **6299.99** | — |

### Jointure P2M COMPLETED (correspondances uniquement)

| Catégorie | Nombre | Total MAD |
|---|---:|---:|
| epicerie | 4 | 2149.98 |
| carburant | 2 | 2050.00 |

Un paiement de 2000.01 MAD ne possède pas de commerçant correspondant.

### Classification des montants

| Classe | Condition | Nombre |
|---|---|---:|
| micro | montant inférieur à 50 | 3 |
| standard | montant entre 50 et 2000 inclus | 8 |
| eleve | montant supérieur à 2000 | 1 |

Valeurs limites : 49.99, 50.00, 50.01, 1999.99, 2000.00 et 2000.01.

### Nettoyage

15 événements en entrée, 3 invalides et 1 doublon à supprimer, soit 11 événements restants si le commerçant non retrouvé est conservé.

## Validation

Depuis la racine du repository :

```powershell
docker compose up -d jupyter
docker compose cp .\spark\batch jupyter:/tmp

docker compose exec -T jupyter /opt/spark/bin/spark-submit `
  --master "local[2]" `
  --conf spark.ui.showConsoleProgress=false `
  --py-files /tmp/batch/dataframe_loader.py `
  /tmp/batch/tests/test_dataframe_fixtures.py
```

Résultat attendu : `Ran 7 tests`, `OK`.

Voir [`test_dataframe_fixtures.py`](../../test_dataframe_fixtures.py).

Ne pas modifier les fixtures communes sans coordination avec les autres développeurs.