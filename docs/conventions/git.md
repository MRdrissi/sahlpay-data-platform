# Conventions Git

Ces règles garantissent la transparence du travail, rendent le code immédiatement accessible aux collaborateurs et minimisent les blocages, conformément aux principes Agile.

## Branches

- Chaque epic possède sa branche : `epic/xx-yyyy`, par exemple `epic/03-spark-sql-dataframes`.
- Ne pas créer de branche par User Story.
- Une sous-branche par subtask est autorisée si le développeur en ressent le besoin. La fusionner dans la branche de l'epic **immédiatement après validation de la subtask**.
- À la fin de l'epic, fusionner sa branche dans `develop` après validation collective du trinôme.

## Commits et partage

- Effectuer **un commit par subtask**, selon la convention `feat(st-xx-yy): zzzz`, où `zzzz` décrit le changement.
- Après validation, pousser immédiatement le commit vers la branche distante de l'epic, sans attendre la fin de la User Story. En cas de sous-branche, la fusionner puis publier la branche de l'epic.
- Synchroniser régulièrement la branche locale avec la branche distante de l'epic, notamment avant de commencer une subtask et avant de publier. Intégrer les changements des collaborateurs et résoudre les conflits avant le push ; ne pas écraser leur travail.

Depuis la branche locale de l'epic, avec un répertoire de travail propre, une synchronisation sans divergence peut se faire ainsi :

```powershell
git pull --ff-only origin epic/03-spark-sql-dataframes
```

Si Git signale une divergence, intégrer les changements distants avant de poursuivre. Adapter le nom de branche à l'epic concerné.

La documentation reste rédigée à la fin de l'US selon les [conventions de documentation](docu.md) ; sa rédaction ne doit pas retarder le partage des subtasks validées.

[Retour au projet](../../README.md)
