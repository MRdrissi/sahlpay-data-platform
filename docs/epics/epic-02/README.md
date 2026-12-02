# EPIC-02 — Spark RDD

Chaîne livrée : **producteur → JSONL validé → MinIO Bronze → analyses RDD → observation de l'exécution Spark**.

| User Story | Réalisation et livrables |
|---|---|
| [US-06 — Historique Bronze](us-06-bronze-history.md) | Génération reproductible de 50 000 événements, validateur, chargement MinIO et notebook S3A |
| [US-07 — Analyses RDD](us-07-analyses-rdd.md) | Filtres, totaux/moyennes par ville, top 5 des commerçants, fixture et six tests de référence |
| [US-08 — Exécution Spark](us-08-spark-execution-analysis.md) | Notebook lineage/DAG, stages/tasks et comparaison des shuffles |

Prérequis : [socle EPIC-01](../epic-01/README.md), puis US-06 → US-07 → US-08. Les commandes s'exécutent en PowerShell depuis la racine du dépôt.

La source commune est `s3a://lake/bronze/history/transactions_history.jsonl` : 50 000 événements, 49 000 identifiants uniques et 1 000 doublons conservés. Les fichiers générés doivent être recréés et chargés sur chaque poste.

Pour EPIC-03, reprendre le [contrat des événements](../epic-01/us-02-producer.md#livrables), les [résultats RDD](us-07-analyses-rdd.md#validation) et la [méthode d'observation](us-08-spark-execution-analysis.md#réutilisation). Toute comparaison DataFrames/SQL doit garder les mêmes données, filtres, doublons et arrondis ; les durées historiques ne constituent pas un benchmark.

[Retour au projet](../../../README.md)
