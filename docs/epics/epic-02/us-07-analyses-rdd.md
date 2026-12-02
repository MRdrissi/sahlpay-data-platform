# US-07 — Analyses RDD

## Objectif

Filtrer les événements Bronze, calculer les totaux/moyennes par ville et classer les cinq commerçants recevant le plus de MAD en paiements terminés.

## Livrables

- [Script PySpark](../../../spark/batch/us07_rdd.py) : `decode_transaction`, `filter_transactions`, `summarize_by_city`, `top_five_merchants` ; résultats affichés au terminal.
- [Six tests](../../../spark/batch/tests/test_us07_rdd.py) et [fixture de 11 événements dont un doublon](../../../spark/batch/tests/fixtures/us07_reference.jsonl).
- Source [préparée par US-06](us-06-bronze-history.md) : `s3a://lake/bronze/history/transactions_history.jsonl`, 50 000 événements, 49 000 identifiants uniques, dix champs. Champs analysés : `type`, `status`, `city`, `amount_mad`, `payee_id`.

## Utilisation

PowerShell à la racine ; `.env` et [dépendances S3A](../epic-01/us-03-dependencies.md) disponibles. Fermer les autres sessions Spark.

```powershell
$OutputEncoding = [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
docker compose up -d --build minio spark-master spark-worker-1 spark-worker-2 jupyter
docker compose cp .\spark\batch jupyter:/tmp
docker compose exec -T jupyter /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 --conf spark.driver.host=jupyter `
  --executor-cores 2 --total-executor-cores 4 /tmp/batch/us07_rdd.py
```

Pour filtrer, ajouter `--type P2M --status COMPLETED --city Marrakech` après le nom du script. Chaque option peut être utilisée seule ; elles se combinent par **ET**. La CLI convertit type/statut en majuscules ; la ville est comparée sans tenir compte de la casse. Les fonctions Python attendent type/statut déjà normalisés.

Règles à conserver pour les comparaisons :

- `textFile` → `map(decode_transaction)` → `cache` ; le premier `count()` matérialise le RDD. Le décodage n'est pas un validateur complet du contrat : utiliser celui d'US-06 en amont.
- Sans filtre, tous les types, statuts et doublons participent aux agrégations. `reduceByKey` somme les couples `(amount_mad, 1)` ; moyenne = total/effectif, en `Decimal`, arrondi au centime `ROUND_HALF_UP`.
- Le top 5 applique toujours **P2M + COMPLETED** à la sélection, somme par `payee_id`, puis utilise `takeOrdered(5)` : total décroissant, identifiant croissant en cas d'égalité. Il peut contenir moins de cinq lignes ; une sélection vide produit un message explicite.
- Le script termine par `spark.stop()` et n'écrit pas de table de sortie.

## Validation

Référence sans filtre, sur le jeu reproductible d'US-06 :

| Ville | Événements | Total (MAD) | Moyenne (MAD) |
|---|---:|---:|---:|
| Agadir | 4 841 | 12 212 339,98 | 2 522,69 |
| Casablanca | 4 911 | 12 260 600,94 | 2 496,56 |
| Fes | 4 889 | 12 227 386,18 | 2 501,00 |
| Kenitra | 4 972 | 12 625 684,72 | 2 539,36 |
| Marrakech | 5 053 | 12 617 919,40 | 2 497,11 |
| Meknes | 4 971 | 12 534 326,64 | 2 521,49 |
| Oujda | 4 909 | 12 165 014,06 | 2 478,10 |
| Rabat | 5 617 | 12 299 897,48 | 2 189,76 |
| Tanger | 5 012 | 12 466 158,51 | 2 487,26 |
| Tetouan | 4 825 | 12 068 612,81 | 2 501,27 |

Filtre `P2M / COMPLETED / Marrakech` : **1 919 événements**, **4 755 142,96 MAD**, moyenne **2 477,93 MAD**.

Le classement global porte sur **18 560 paiements et 300 commerçants** :

| Rang | Commerçant | Total (MAD) |
|---:|---|---:|
| 1 | M-018 | 218 217,62 |
| 2 | M-099 | 212 676,91 |
| 3 | M-202 | 210 883,27 |
| 4 | M-130 | 205 252,84 |
| 5 | M-223 | 204 149,16 |

Avec `--city Marrakech`, M-223 est premier avec **204 149,16 MAD**. Rejouer les tests après la copie du dossier batch :

```powershell
docker compose exec -T jupyter /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 --conf spark.driver.host=jupyter `
  --conf spark.ui.showConsoleProgress=false --executor-cores 2 --total-executor-cores 4 `
  --py-files /tmp/batch/us07_rdd.py /tmp/batch/tests/test_us07_rdd.py
```

Attendu : `Ran 6 tests`, `OK`. Les tests utilisent trois partitions et couvrent décodage/doublon, filtres, villes, classement, analyses filtrées et sélection vide. Repères : Casablanca = 120,01 MAD / 2 = 60,01 après arrondi ; à 40,00 MAD, M-005 devance M-006 pour la cinquième place.

Preuves : [premier calcul historique : 3 transactions, 100 MAD](../../screenshots/epic-02/us-07/01-premier-calcul-rdd.png), [objet Bronze](../../screenshots/epic-02/us-07/02-source-bronze-minio.png), [lecture](../../screenshots/epic-02/us-07/03-lecture-bronze-rdd.png), [filtres](../../screenshots/epic-02/us-07/04-filtres-rdd.png), [villes](../../screenshots/epic-02/us-07/05-montants-par-ville.png), [top 5](../../screenshots/epic-02/us-07/06-top-cinq-commercants.png), [tests](../../screenshots/epic-02/us-07/07-tests-reference.png).

## Réutilisation

[US-08](us-08-spark-execution-analysis.md) réutilise les fonctions dans une session persistante pour observer Spark UI. US-13 pourra comparer RDD, DataFrames et SQL avec les mêmes données, filtres, doublons et arrondis. Utiliser les résultats Marrakech, ville entière puis P2M COMPLETED, pour vérifier le périmètre avant de mesurer les performances.
