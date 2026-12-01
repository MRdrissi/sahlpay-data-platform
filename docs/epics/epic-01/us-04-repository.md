# US-04 — Organisation du dépôt

## Objectif

Permettre aux prochaines US de retrouver les sources, les procédures et les données reproductibles sans versionner les secrets ni les fichiers générés.

## Livrables

| Emplacement | Usage actuel / prévu |
|---|---|
| [README racine](../../../README.md) | Architecture cible, démarrage et index des epics |
| [infrastructure](../../../infrastructure) | Image Jupyter et configuration Spark |
| [producer](../../../producer/README.md) | Générateur, adaptateurs et tests métier |
| [spark/batch](../../../spark/batch) | US-07 RDD et ses tests ; futurs DataFrames/SQL |
| [spark/streaming](../../../spark/streaming) | Emplacement réservé au streaming |
| [graph](../../../graph) | Test GraphX ; emplacement GraphFrames |
| [notebooks](../../../notebooks) | Validations et analyse de l'exécution Spark |
| [data](../../../data) | Données générées localement ; seul `.gitkeep` est versionné |
| [docs/epics](..) et [captures](../../screenshots) | Guides par US et preuves historiques |
| [services](../../../services) | Emplacement réservé au bonus microservices/dashboard |

[.gitignore](../../../.gitignore) exclut notamment `.env`, environnements Python, données locales, Parquet, checkpoints et fichiers de build. Exception JSONL versionnée : [fixture US-07](../../../spark/batch/tests/fixtures/us07_reference.jsonl). [.gitattributes](../../../.gitattributes) normalise les scripts/configurations Linux en LF, les scripts Windows en CRLF et traite les captures comme binaires.

## Utilisation

Suivre le [démarrage](../../../README.md#démarrage) et les [conventions Git](../../conventions/git.md). Les commandes des guides partent de la racine ; les notebooks sont montés automatiquement dans Jupyter, mais `spark/batch` doit être copié avec `docker compose cp .\spark\batch jupyter:/tmp`. Une recréation du conteneur impose de refaire cette copie.

## Validation

Vérifier `git status --short`, `git diff --check` et `git ls-files`. Contrôler les exclusions avec `git check-ignore .env data/merchants.json data/transactions_history.jsonl`. Les dossiers réservés avec `.gitkeep` ne représentent pas des fonctionnalités déjà implémentées.

## Réutilisation

Appliquer les [conventions de documentation](../../conventions/docu.md) : une page à la fin de chaque US, un bilan rédigé par un membre du trinôme à la fin de l'epic et des captures classées par epic/US. Garder les procédures détaillées auprès de leur propriétaire et utiliser des liens relatifs.
