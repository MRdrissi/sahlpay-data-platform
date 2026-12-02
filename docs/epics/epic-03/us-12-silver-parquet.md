
# US-12 — Export des données Silver en Parquet partitionné

## 1. Objectif

Cette User Story implémente un pipeline batch reproductible
permettant de transformer les transactions historiques de la
couche Bronze en données nettoyées, enrichies et persistées
dans la couche Silver du Data Lake MinIO.

Le pipeline repose sur PySpark et s'inscrit dans une architecture
Medallion.

## 2. Périmètre fonctionnel

| Sous-tâche | Responsabilité |
|---|---|
| ST-12-01 | Nettoyage et déduplication des transactions |
| ST-12-02 | Construction du DataFrame Silver enrichi |
| ST-12-03 | Export Parquet partitionné dans MinIO |
| ST-12-04 | Validation de l'intégrité et documentation |

## 3. Architecture du pipeline

```mermaid
flowchart TD
    A["MinIO Bronze : JSONL — 50 000 événements"]
    B["US-09 : Lecture avec schéma explicite"]
    C["ST-12-01 : Nettoyage et déduplication"]
    D["ST-12-02 : Enrichissement amount_band"]
    E["ST-12-03 : Export Parquet partitionné"]
    F["MinIO Silver : 49 000 événements"]
    G["ST-12-04 : Validation après relecture"]

    A --> B --> C --> D --> E --> F --> G
```

### Environnement technique

- Apache Spark 3.5.7.
- PySpark avec Python 3.10.12 dans Docker.
- Java 17.
- Spark Standalone : un Master et deux Workers.
- Deux Executors de deux cœurs et 1 Gio de mémoire chacun.
- MinIO accessible via Hadoop S3A.
- Conteneur Jupyter utilisé pour héberger le Spark Driver.

Kafka n'est pas nécessaire à cette exécution batch.

## 4. Organisation du code

| Fichier | Responsabilité |
|---|---|
| `dataframe_loader.py` | Chargement des transactions Bronze |
| `us11_amount_band.py` | Classification native des montants |
| `us12_cleaning.py` | Validation et déduplication |
| `us12_silver.py` | Construction du DataFrame Silver |
| `us12_export.py` | Écriture Parquet partitionnée |
| `run_us12_export.py` | Orchestration ETL et validation |
| `tests/test_us12_cleaning.py` | Tests du nettoyage |
| `tests/test_us12_silver.py` | Tests de construction Silver |

Tous ces modules se trouvent dans `spark/batch/`.

## 5. Source et destination

### Bronze

```text
s3a://lake/bronze/history/transactions_history.jsonl
```

Format : JSON Lines.

Nombre initial d'événements : 50 000.

### Silver

```text
s3a://lake/silver/transactions_history/
```

Format : Apache Parquet.

Colonne de partitionnement : `city`.

Nombre final d'événements : 49 000.

## 6. Nettoyage des transactions — ST-12-01

### 6.1 Champs obligatoires

Le nettoyage vérifie la présence des dix champs du schéma
transactionnel.

Les champs textuels nuls, vides ou composés uniquement
de caractères blancs sont rejetés.

Les montants et les timestamps doivent également être
non nuls.

### 6.2 Règles métier

- Types autorisés : P2M et P2P.
- Canaux autorisés : APP, QR et USSD.
- Statuts autorisés : INITIATED, AUTHORIZED, COMPLETED,
  REJECTED et REVERSED.
- Ville appartenant aux dix villes autorisées.
- Montant strictement positif.
- Bénéficiaire P2M commençant par M-.
- Bénéficiaire P2P commençant par W-.

### 6.3 Déduplication déterministe

La clé de déduplication est composée de :

```python
("tx_id", "status")
```

Les différents états associés à une même transaction
sont conservés.

Une fenêtre Spark permet de sélectionner l'événement
le plus récent pour chaque couple transaction/statut.

En cas d'égalité du timestamp, les autres colonnes
permettent de départager les événements de manière
déterministe.

Cette politique de sélection constitue un choix
d'implémentation.

### 6.4 Résultats du nettoyage

| Métrique | Valeur |
|---|---:|
| Événements en entrée | 50 000 |
| Champs obligatoires manquants | 0 |
| Événements métier invalides | 0 |
| Doublons supprimés | 1 000 |
| Événements en sortie | 49 000 |
| Total supprimé | 1 000 |

Équation d'intégrité :

50 000 = 49 000 + 0 + 0 + 1 000

Taux de conservation : 98 %.

## 7. Construction du DataFrame Silver — ST-12-02

La fonction `build_silver_dataframe()` réutilise
les composants existants :

```python
cleaned_df, metrics = clean_transactions(bronze_df)

silver_df = add_amount_band_native(cleaned_df)
```

L'enrichissement utilise les fonctions natives Spark,
sans UDF Python.

### 7.1 Classification des montants

| Condition | amount_band |
|---|---|
| 0 < montant < 50 MAD | micro |
| 50 <= montant <= 2 000 MAD | standard |
| montant > 2 000 MAD | eleve |

### 7.2 Schéma logique Silver

| Colonne | Type Spark |
|---|---|
| tx_id | StringType |
| type | StringType |
| payer_wallet | StringType |
| payee_id | StringType |
| device_id | StringType |
| city | StringType |
| channel | StringType |
| status | StringType |
| amount_mad | DecimalType(18,2) |
| event_time | TimestampType |
| amount_band | StringType |

Les dix colonnes Bronze sont conservées.

La colonne amount_band est ajoutée sans modification
du nombre de lignes.

### 7.3 Distribution par type

| Type | Bronze | Silver | Doublons supprimés |
|---|---:|---:|---:|
| P2M | 32 123 | 31 465 | 658 |
| P2P | 17 877 | 17 535 | 342 |
| Total | 50 000 | 49 000 | 1 000 |

### 7.4 Distribution par classification

| Classification | Effectif Silver |
|---|---:|
| micro | 827 |
| standard | 19 182 |
| eleve | 28 991 |
| Total | 49 000 |

Aucune classification incorrecte n'a été détectée
lors des tests sur le jeu de référence.

## 8. Export Parquet — ST-12-03

### 8.1 Stratégie d'écriture

L'écriture utilise le DataFrameWriter de Spark :

```python
(
    silver_df.write
    .mode("overwrite")
    .option("partitionOverwriteMode", "static")
    .partitionBy("city")
    .parquet(SILVER_PATH)
)
```

Le mode overwrite remplace l'historique Silver
lors d'une reconstruction complète.

Ce choix évite l'accumulation de données lors
de réexécutions successives sur la même source.

### 8.2 Partitionnement physique

```text
lake/
└── silver/
    └── transactions_history/
        ├── _SUCCESS
        ├── city=Agadir/
        ├── city=Casablanca/
        ├── city=Fes/
        ├── city=Kenitra/
        ├── city=Marrakech/
        ├── city=Meknes/
        ├── city=Oujda/
        ├── city=Rabat/
        ├── city=Tanger/
        └── city=Tetouan/
```

Le partitionnement permet notamment à Spark
d'appliquer le Partition Pruning pour les requêtes
filtrées sur la colonne city.

### 8.3 Distribution par partition

| Ville | Événements |
|---|---:|
| Agadir | 4 742 |
| Casablanca | 4 821 |
| Fes | 4 792 |
| Kenitra | 4 866 |
| Marrakech | 4 961 |
| Meknes | 4 867 |
| Oujda | 4 807 |
| Rabat | 5 495 |
| Tanger | 4 908 |
| Tetouan | 4 741 |
| Total | 49 000 |

Résultats physiques observés :

- 10 partitions par ville.
- 40 fichiers Parquet.
- Présence du marqueur _SUCCESS.

Le nombre de fichiers Parquet dépend du
partitionnement de calcul et du plan d'exécution.
Il ne constitue pas un invariant métier.

## 9. Procédure d'exécution reproductible

Les commandes suivantes sont exécutées depuis
la racine du repository avec PowerShell.

### 9.1 Prérequis

- Docker Desktop opérationnel.
- Configuration Docker Compose disponible.
- Image Jupyter SahlPay disponible ou constructible.
- Variables MinIO configurées selon le fichier .env.example.
- Bucket lake existant.
- Historique Bronze déjà généré et chargé dans MinIO
  conformément à l'US-06.
- Aucun traitement concurrent sur le chemin Silver.

### 9.2 Démarrage de l'infrastructure

```powershell
docker compose up -d --no-deps minio spark-master

docker compose up -d --no-deps spark-worker-1 spark-worker-2

docker compose up -d --no-deps jupyter

docker compose ps
```

Interfaces disponibles :

- MinIO Console : http://localhost:9001
- Spark Master : http://localhost:8080
- JupyterLab : http://localhost:8888

Vérifier la présence des deux Workers actifs et
du fichier Bronze dans MinIO avant de continuer.

### 9.3 Transfert des modules Python

Le repository complet n'étant pas monté dans Jupyter,
les modules nécessaires sont transférés dans
un répertoire temporaire du conteneur.

```powershell
docker compose exec -T jupyter mkdir -p /tmp/sahlpay-us12/spark/batch

$modules = @(
    "dataframe_loader.py",
    "us11_amount_band.py",
    "us12_cleaning.py",
    "us12_silver.py",
    "us12_export.py"
)

foreach ($module in $modules) {
    docker compose cp "./spark/batch/$module" "jupyter:/tmp/sahlpay-us12/spark/batch/$module"

    if ($LASTEXITCODE -ne 0) {
        throw "Module transfer failed: $module"
    }
}

docker compose cp "./spark/batch/run_us12_export.py" "jupyter:/tmp/sahlpay-us12/run_us12_export.py"

if ($LASTEXITCODE -ne 0) {
    throw "Runner transfer failed"
}
```

Les fichiers doivent être retransférés après
modification du code ou recréation du conteneur.

### 9.4 Première exécution

```powershell
docker compose exec -T jupyter /opt/spark/bin/spark-submit `
    --master spark://spark-master:7077 `
    --deploy-mode client `
    --conf spark.driver.host=jupyter `
    --conf spark.driver.bindAddress=0.0.0.0 `
    --conf spark.pyspark.python=python3 `
    --conf spark.pyspark.driver.python=python3 `
    /tmp/sahlpay-us12/run_us12_export.py
```

Sans argument, le script refuse de remplacer
un historique Silver existant.

### 9.5 Modes d'exécution

| Argument | Comportement |
|---|---|
| Aucun | Première écriture |
| --validate-only | Validation sans écriture |
| --overwrite-existing | Reconstruction complète de Silver |

Pour valider les données existantes, utiliser
la commande spark-submit précédente en ajoutant
l'argument `--validate-only` après le nom du script.

Pour reconstruire volontairement la couche Silver,
utiliser l'argument `--overwrite-existing`.

Les deux arguments sont mutuellement exclusifs.

Le mode overwrite-existing remplace les données
du chemin Silver cible. Il doit être utilisé
uniquement pour une reconstruction autorisée.

## 10. Validation des données Silver — ST-12-04

### 10.1 Relecture

```python
persisted = spark.read.parquet(SILVER_PATH)
```

La lecture permet de reconstruire les onze colonnes
du DataFrame, y compris la colonne de partition city.

### 10.2 Vérification du schéma

La comparaison porte sur les noms et types
des colonnes.

```python
expected_types = dict(silver.dtypes)
actual_types = dict(persisted.dtypes)
```

L'ordre physique des colonnes peut différer
après relecture des fichiers partitionnés.

### 10.3 Vérification des effectifs et de l'unicité

Les données persistées contiennent 49 000 événements.

Aucune clé composite tx_id/status dupliquée
n'a été détectée.

### 10.4 Équivalence avant et après écriture

Les colonnes sont réalignées avant comparaison :

```python
aligned = persisted.select(*silver.columns)

missing_rows = silver.exceptAll(aligned).count()

unexpected_rows = aligned.exceptAll(silver).count()
```

Résultats :

- Lignes manquantes : 0.
- Lignes inattendues : 0.

La comparaison bidirectionnelle vérifie le contenu
des données, et pas uniquement leur cardinalité.

### 10.5 Vérification du partitionnement

Les chemins des fichiers sont récupérés avant
la mise en cache du DataFrame.

```python
persisted = spark.read.parquet(SILVER_PATH)

files = persisted.inputFiles()

persisted = persisted.cache()
```

Cette organisation évite le problème rencontré
lors de la première validation, où inputFiles()
retournait une liste vide après la mise en cache.

Les chemins obtenus permettent de vérifier
la présence des fichiers Parquet et des
dix partitions physiques attendues.

### 10.6 Synthèse des contrôles

| Contrôle | Résultat |
|---|---|
| Lecture Parquet | OK |
| Schéma logique | 11 colonnes |
| Effectif Silver | 49 000 |
| Doublons résiduels | 0 |
| Partitions physiques | 10 |
| Fichiers Parquet | 40 |
| Lignes manquantes | 0 |
| Lignes inattendues | 0 |

## 11. Validation de l'idempotence

Deux écritures successives ont été réalisées
sur le cluster Spark Standalone.

La première écriture a ensuite été contrôlée
en mode validate-only après correction du
recensement des fichiers physiques.

La deuxième écriture a été exécutée avec
l'argument overwrite-existing.

| Indicateur | Écriture 1 | Écriture 2 |
|---|---:|---:|
| Événements Bronze | 50 000 | 50 000 |
| Événements Silver | 49 000 | 49 000 |
| Colonnes | 11 | 11 |
| Partitions | 10 | 10 |
| Fichiers Parquet | 40 | 40 |
| Doublons résiduels | 0 | 0 |
| Lignes manquantes | 0 | 0 |
| Lignes inattendues | 0 | 0 |

Applications Spark de référence :

- Validation de la première écriture :
  app-20261202014701-0002.
- Deuxième écriture :
  app-20261202020909-0003.

Messages finaux obtenus :

```text
===== SILVER VALIDATION SUCCESS =====
```

```text
===== SILVER EXPORT SUCCESS =====
```

L'idempotence logique est démontrée sur le
jeu de référence pour des exécutions séquentielles
réussies à partir d'une source inchangée.

## 12. Tests automatisés

Les tests locaux utilisent PySpark en mode local[2].

### Nettoyage

```powershell
python -m unittest discover -s spark/batch/tests -p "test_us12_cleaning.py" -v
```

Résultat : 7 tests réussis.

### Construction Silver

```powershell
python -m unittest discover -s spark/batch/tests -p "test_us12_silver.py" -v
```

Résultat : 4 tests réussis.

### Bilan

| Suite | Tests réussis |
|---|---:|
| ST-12-01 | 7/7 |
| ST-12-02 | 4/4 |
| Total | 11/11 |

Ces tests locaux sont complétés par les validations
d'intégration réalisées sur Spark 3.5.7 et MinIO.

## 13. Preuves de validation

### 13.1 Validation du DataFrame Silver

![Validation Silver](../../screenshots/epic-03/us-12/01-silver-export-validation.png)

### 13.2 Partitions visibles dans MinIO

![Partitions MinIO](../../screenshots/epic-03/us-12/02-minio-city-partitions.png)

### 13.3 Fichiers Parquet générés

![Fichiers Parquet](../../screenshots/epic-03/us-12/03-minio-parquet-files.png)

## 14. Limites techniques

- Le mode overwrite ne garantit pas l'atomicité
  en cas d'interruption pendant l'écriture.
- Le pipeline ne protège pas contre les écritures
  concurrentes sur le même chemin.
- La reconstruction complète est adaptée au
  traitement batch historique de cette User Story.
- Le transfert des modules Python dans Jupyter
  reste manuel via Docker Compose.
- Les noms et le nombre des fichiers Parquet
  peuvent varier entre les exécutions.
- La politique de déduplication conserve le timestamp
  le plus récent pour chaque clé composite.
- Le jeu Bronze de référence ne contient pas
  plusieurs statuts par transaction. Leur conservation
  est vérifiée par des tests synthétiques.
- Des ResourceWarning liés à des sockets ont été
  observés pendant certains tests PySpark locaux,
  sans provoquer d'échec. Leur cause exacte
  n'a pas été investiguée.

## 15. Traçabilité Git

| Sous-tâche | Commit |
|---|---|
| ST-12-01 | 2296fa0 |
| ST-12-02 | 1ff02dc |
| ST-12-03 | 97b6fbe |

## 16. Conclusion

L'US-12 établit un pipeline batch fonctionnel
entre les couches Bronze et Silver du Data Lake.

À partir de 50 000 événements bruts, le pipeline
produit 49 000 événements nettoyés et enrichis,
persistés dans MinIO au format Parquet avec un
partitionnement par ville.

La validation après relecture confirme la conformité
du schéma, l'unicité des clés transactionnelles et
l'équivalence du contenu avant et après persistance.

La couche Silver constitue ainsi une base structurée
pour les traitements analytiques des prochaines
User Stories.

