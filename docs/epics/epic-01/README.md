# EPIC-01 — Infrastructure Big Data

Socle livré : six services Docker, un producteur de données simulées, les dépendances Spark et les procédures de validation du cluster.

| User Story | Réalisation et livrables |
|---|---|
| [US-01 — Infrastructure](us-01-infrastructure.md) | Compose, image Jupyter, réseau, volumes et premier calcul distribué |
| [US-02 — Producteur](us-02-producer.md) | Modes JSONL/Kafka, contrat des événements, référentiel de 300 commerçants et tests métier |
| [US-03 — Dépendances](us-03-dependencies.md) | Kafka/S3A, Parquet, Delta Lake, GraphFrames et GraphX validés |
| [US-04 — Dépôt](us-04-repository.md) | Organisation, exclusions Git, fins de ligne et conventions de contribution |
| [US-05 — Validation du cluster](us-05-cluster-validation.md) | Topic `transactions` à 3 partitions, bucket `lake`, calcul sur les deux Workers |

Pour un nouveau poste : démarrer avec US-01, initialiser les ressources avec US-05, puis suivre US-03 et le [guide du producteur](../../../producer/README.md). L'[EPIC-02](../epic-02/README.md) reprend ce socle pour charger Bronze et analyser les événements.

Les preuves historiques sont liées dans chaque US. L'environnement reste une preuve de concept locale, sans haute disponibilité ni sauvegarde externe. Les tests d'intégration des dépendances ne constituent pas un pipeline streaming de production.

[Retour au projet](../../../README.md)
