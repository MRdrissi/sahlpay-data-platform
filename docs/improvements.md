# Améliorations du projet

Ce document centralise les améliorations transversales apportées au projet afin d'en informer tous les collaborateurs.

## 01 — Accès direct au code Spark depuis Jupyter

**Date :** 02/12/2026

Le répertoire `spark/` est désormais monté directement dans le conteneur Jupyter via Docker Compose.

**Avantages :**

- Accès direct aux modules `batch/` et `streaming/`.
- Synchronisation automatique des modifications locales et des `git pull`.
- Plus besoin de `docker compose cp`.
- Aucun redémarrage du conteneur après modification du code Python.

**À faire une seule fois après le git pull :**

```powershell
docker compose up -d --no-deps --force-recreate jupyter
```

**Dans les nouveaux notebooks :**

```python
%load_ext autoreload
%autoreload 2

import sys

sys.path.insert(0, "/home/spark/spark/batch")
sys.path.insert(0, "/home/spark/spark/streaming")
```

Le montage concerne uniquement le Driver Jupyter. Pour distribuer les modules nécessaires aux Executors, utiliser `--py-files` ou `sc.addPyFile()` selon le besoin.

Cette procédure remplace progressivement les anciennes méthodes de copie vers `/tmp/batch` et `/tmp/streaming`.
