# EPIC-03 — Spark SQL & DataFrames

Chaîne livrée : **MinIO Bronze → DataFrames → analyses structurées
→ nettoyage et enrichissement → MinIO Silver (Parquet)**.

## Réalisations

| User Story | Réalisation et livrables |
|---|---|
| [US-09 — Chargement DataFrames](us-09-dataframe-loading.md) | Schémas explicites, chargement Bronze et référentiel commerçants, fixtures communes |
| [US-10 — Analyses structurées](us-10-structured-analytics.md) | Filtres, agrégations DataFrames et SQL, Top 5 et jointure commerciale |
| [US-11 — Classification des montants](us-11-amount-band.md) | UDF Python, fonctions natives Spark et comparaison des performances |
| [US-12 — Silver Parquet](us-12-silver-parquet.md) | Nettoyage, déduplication, enrichissement et export Parquet partitionné par ville |
| [US-13 — Optimisation Spark](us-13-spark-optimization.md) | Catalyst, plans d'exécution, stratégies de jointure et benchmarks RDD/DataFrames/SQL |

## Validation

| Indicateur | Résultat |
|---|---:|
| Événements Bronze | 50 000 |
| Commerçants uniques | 300 |
| Équivalence RDD / DataFrames / SQL | Validée |
| Événements P2M enrichis | 32 123 |
| Doublons supprimés | 1 000 |
| Événements Silver | 49 000 |
| Doublons résiduels Silver | 0 |
| Partitions Silver par ville | 10 |
| Colonnes Silver | 11 |
| Idempotence logique de l'export | Validée |

### Tests automatisés

| User Story | Tests réussis |
|---|---:|
| US-09 | 16/16 |
| US-10 | 33/33 |
| US-11 | 6/6 |
| US-12 | 11/11 |
| US-13 | 24/24 |
| **Total documenté** | **90/90** |

### Performances observées

- Fonctions natives : 14,61 fois plus rapides que l'UDF Python
  lors du benchmark local.
- BroadcastHashJoin : environ 10 fois plus rapide que SortMergeJoin
  sur le référentiel des commerçants.
- DataFrames et Spark SQL plus rapides que les RDD sur les
  agrégations comparées.

Ces résultats restent propres aux environnements et protocoles
décrits dans les US-11 et US-13.

## Réutilisation

Source Bronze :
`s3a://lake/bronze/history/transactions_history.jsonl`

Destination Silver :
`s3a://lake/silver/transactions_history/`

Les traitements suivants doivent privilégier les schémas explicites,
les fonctions natives Spark et les API structurées.

Les fonctions de chargement, nettoyage et enrichissement sont
réutilisables pour les prochaines couches du Data Lake.

Les commandes, tests, captures et limites techniques sont détaillés
dans les documentations individuelles.

[EPIC-02 — Spark RDD](../epic-02/README.md) ·
[Retour au projet](../../../README.md)
