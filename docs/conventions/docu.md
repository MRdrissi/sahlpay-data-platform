# Conventions de documentation

Une documentation courte et utile permet aux collaborateurs de comprendre, reproduire et réutiliser le travail sans multiplier les comptes rendus.

## User Stories

- Rédiger **une seule documentation par User Story**, à la fin de l'US, et non à chaque subtask : `docs/epics/epic-xx/us-xx-yyyy.md`.
- Utiliser les sections **Objectif, Livrables, Utilisation, Validation, Réutilisation**.
- Conserver les commandes reproductibles, chemins, contrats de données, configurations, résultats de référence et limitations nécessaires aux prochaines US.
- Éviter les répétitions, la théorie superflue et les logs détaillés ; renvoyer aux sources et aux guides existants avec des liens relatifs.

## Epics

À la fin de chaque epic, un membre du trinôme rédige `docs/epics/epic-xx/README.md`. Ce bilan résume les réalisations et les livrables, et fournit les liens vers les documentations individuelles des US.

## Captures d'écran

Classer les captures dans `docs/screenshots/epic-xx/us-xx/`. Ne créer que les dossiers disposant de captures.

Nommer les fichiers en minuscules, avec des mots séparés par des tirets et un préfixe numérique suivant l'ordre logique des validations : `01-spark-master-workers.png`. Omettre les préfixes epic et US, déjà présents dans le chemin.

Après tout déplacement ou renommage, actualiser les références dans les documents et notebooks et vérifier les liens.

[Conventions Git](git.md) · [Retour au projet](../../README.md)
