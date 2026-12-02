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

## 02 — Initialisation automatique des topics Kafka

**Date :** 02/12/2026

Le service `kafka-init` initialise automatiquement le topic `transactions` après validation de la disponibilité du broker Kafka.

**Avantages :**

- Création automatique du topic `transactions` avec trois partitions et un facteur de réplication de 1.
- Vérification de la disponibilité du broker via un healthcheck.
- Désactivation de la création implicite des topics.
- Initialisation idempotente et conservation des données existantes.
- Détection des configurations incorrectes.

**Utilisation :**

```powershell
docker compose up -d
```

**Vérification :**

```powershell
docker compose ps -a
docker compose logs kafka-init
```

Le service `kafka-init` doit se terminer avec le statut `Exited (0)` avant de lancer le producteur ou les traitements streaming.

Pour les environnements existants dont le topic possède moins de trois partitions :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --alter --topic transactions --partitions 3
```

Cette amélioration remplace la création manuelle du topic `transactions` décrite dans l'US-05. Les autres topics de test doivent désormais être créés explicitement.
