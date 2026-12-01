# US-06 — Historique Bronze

## Objectif

Préparer 50 000 événements simulés pour les traitements RDD puis DataFrames/SQL, sans nettoyage de Bronze.

## Livrables

- [Producteur et contrat des dix champs](../epic-01/us-02-producer.md), [validateur JSONL](../../../producer/validation/validate_history.py) et [notebook S3A](../../../notebooks/04_us06_bronze_validation.ipynb).
- Fichiers locaux : `data/transactions_history.jsonl`, `data/merchants.json` (300 commerçants), non versionnés.
- Objet commun aux US suivantes : **`s3a://lake/bronze/history/transactions_history.jsonl`**.

## Utilisation

PowerShell à la racine. Préparer `.env` avec [US-01](../epic-01/us-01-infrastructure.md#utilisation), puis installer le producteur selon son [README](../../../producer/README.md#installation).

```powershell
docker compose up -d --build minio spark-master spark-worker-1 spark-worker-2 jupyter
& .\producer\.venv\Scripts\python.exe -m producer `
  --mode file --n 50000 --output data/transactions_history.jsonl `
  --merchants data/merchants.json --seed 42 `
  --start-time "2026-11-07T08:00:00Z" --duration-seconds 14400
& .\producer\.venv\Scripts\python.exe -m producer.validation.validate_history `
  --input data/transactions_history.jsonl --expected-count 50000
& .\producer\.venv\Scripts\python.exe -m unittest -v producer.tests.test_producer
```

Le référentiel absent est créé avec la graine 42, puis réutilisé. Pour retrouver les résultats de référence, sauvegarder et retirer un ancien `merchants.json` généré avec d'autres paramètres avant de relancer la génération. Le fichier JSONL de sortie est remplacé.

```powershell
docker compose exec minio sh -c 'mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"'
docker compose exec minio mc mb --ignore-existing local/lake
docker compose cp data/transactions_history.jsonl minio:/tmp/transactions_history.jsonl
docker compose exec minio mc cp /tmp/transactions_history.jsonl local/lake/bronze/history/transactions_history.jsonl
docker compose exec minio mc stat local/lake/bronze/history/transactions_history.jsonl
```

Contrôler l'intégrité du transfert par un aller-retour binaire (ne pas utiliser une redirection texte PowerShell pour le JSONL) :

```powershell
docker compose exec minio mc cp local/lake/bronze/history/transactions_history.jsonl /tmp/us06-roundtrip.jsonl
$us06Check = Join-Path ([System.IO.Path]::GetTempPath()) ("us06-" + [guid]::NewGuid() + ".jsonl")
docker compose cp minio:/tmp/us06-roundtrip.jsonl $us06Check
$sourceHash = (Get-FileHash data/transactions_history.jsonl -Algorithm SHA256).Hash
$storedHash = (Get-FileHash $us06Check -Algorithm SHA256).Hash
if ($sourceHash -ne $storedHash) { throw "SHA-256 différent après transfert" }
Remove-Item -LiteralPath $us06Check
```

Dans Jupyter (http://localhost:8888), exécuter `04_us06_bronze_validation.ipynb`. Il transmet les identifiants MinIO à Spark, vérifie le texte puis le JSON et termine par `spark.stop()`.

## Validation

| Contrôle | Référence |
|---|---|
| Validateur Python | `VALIDATION OK` ; 50 000 événements, 49 000 identifiants uniques, 1 000 doublons `(tx_id, status)` |
| MinIO | Objet présent ; SHA-256 source/objet identiques à vérifier avec les commandes ci-dessus |
| Spark `read.text` puis `read.json` | 50 000 lignes dans chaque lecture ; dix colonnes JSON |
| Premier événement | `TX-0000000001`, P2M COMPLETED, M-013, Marrakech, 4 603,13 MAD, `2026-11-07T08:00:00Z` |

L'ancienne documentation déclarait le contrôle SHA-256 réalisé sans enregistrer l'empreinte ; aucun digest de référence n'est disponible dans le dépôt. Les sorties du notebook attestent le comptage et la lecture JSON, pas l'intégrité binaire.

## Réutilisation

[US-07](us-07-analyses-rdd.md) lit ce fichier avec `textFile` ; US-09 pourra utiliser `spark.read.schema(...).json(...)`. Le notebook US-06 infère actuellement `amount_mad` en `double` et `event_time` en `string` : définir explicitement les types lors des prochaines US, notamment pour les montants et dates. Conserver les doublons et événements retardés dans Bronze. Chaque collaborateur doit générer et charger sa copie locale avant les analyses.
