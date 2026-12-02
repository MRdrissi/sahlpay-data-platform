# DataFrame Test Fixtures

Jeux de données déterministes pour tester les traitements Spark DataFrames et SQL sans MinIO.

## Jeux de données

| Fichier | Enregistrements | Contenu |
|---|---:|---|
| `transactions.jsonl` | 12 | P2M/P2P, cinq statuts, doublon et montants limites |
| `merchants.json` | 4 | Référentiel des commerçants |
| `invalid_transactions.jsonl` | 3 | Montant null, montant zéro et statut invalide |

## Utilisation

Avec une SparkSession en mode `local[2]`, utiliser les fonctions de [`dataframe_loader.py`](../../../dataframe_loader.py) :

```python
import sys

sys.path.insert(0, "/tmp/batch")

from dataframe_loader import load_transactions, load_merchants

fixtures = "/tmp/batch/tests/fixtures/dataframes"

transactions = load_transactions(spark, f"{fixtures}/transactions.jsonl")
merchants = load_merchants(spark, f"{fixtures}/merchants.json")
invalid = load_transactions(spark, f"{fixtures}/invalid_transactions.jsonl")

raw_transactions = transactions.unionByName(invalid)
```

Voir la [documentation US-09](../../../../../docs/epics/epic-03/us-09-dataframe-loading.md) pour la préparation de l'environnement.

## Résultats de référence

### Transactions

- 12 événements, 10 identifiants distincts, 8 événements COMPLETED.
- 11 événements après déduplication par `(tx_id, status)`.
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

Un paiement de 2000.01 MAD reste sans correspondance.

### Classification des montants

| Classe | Condition | Nombre |
|---|---|---:|
| micro | montant < 50 | 3 |
| standard | 50 ≤ montant ≤ 2000 | 8 |
| eleve | montant > 2000 | 1 |

Valeurs limites : `49.99`, `50.00`, `50.01`, `1999.99`, `2000.00`, `2000.01`.

### Nettoyage

15 événements − 3 invalides − 1 doublon = **11 événements**, si le bénéficiaire sans correspondance est conservé.

## Validation

Depuis la racine du repository :

```powershell
docker compose up -d jupyter
docker compose exec -T -u root jupyter rm -rf /tmp/batch
docker compose cp .\spark\batch jupyter:/tmp

docker compose exec -T jupyter /opt/spark/bin/spark-submit `
  --master "local[2]" `
  --conf spark.ui.showConsoleProgress=false `
  --py-files /tmp/batch/dataframe_loader.py `
  /tmp/batch/tests/test_dataframe_fixtures.py
```

Résultat : **9/9 tests réussis**.

Voir [`test_dataframe_fixtures.py`](../../test_dataframe_fixtures.py).

Ne pas modifier les fixtures sans coordination avec les collaborateurs.