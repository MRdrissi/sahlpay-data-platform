# US-28 — Export Parquet et visualisation des sous-graphes suspects

**EPIC-06 · SBD-35 · ST-28-01 à ST-28-04**

Le dashboard de l’EPIC-07 peut lire les signalements dans **`s3a://lake/gold/graph_analysis/`**.
Chaque ligne contient un signalement de l’[US-27](us-27-anomaly-thresholds.md) et les arêtes du graphe Silver qui l’expliquent.
Sur l’historique de référence (graine 42), la relecture de Gold donne **4 lignes, 7 colonnes et 3 partitions**.

## 1. Résultats sur le graphe complet

| Partition `anomaly_type` | Entité | Membres | Activité sur toutes les arêtes | Score |
| --- | --- | ---: | --- | ---: |
| `collector` | `W-88999` | 40 | 400 virements reçus, 7 017,72 MAD | 13,33 |
| `shared_device` | `D-FRAUD-SHARED-000` | 16 | 160 utilisations de l’appareil | 5,33 |
| `transfer_cycle` | `W-88101` | 3 | 240 virements, 28 800,00 MAD | 80,00 |
| `transfer_cycle` | `W-13087` | 3 | 3 virements, 5 776,79 MAD | 1,00 |

Le cycle suivant apparaît dans les données sans faire partie des scénarios injectés.
Chaque arête porte un seul virement, juste au seuil de détection. Le cycle injecté autour de `W-88101` en compte 80 par arête.
Cette différence explique les deux scores. Les montants agrégés ne permettent de déduire ni la chronologie des virements ni une intention frauduleuse.

```mermaid
flowchart LR
    n0(["W-13087"]):::focus
    n1["W-18138"]:::wallet
    n2["W-16501"]:::wallet
    n0 -->|"1 tx · 2 045,66 MAD"| n1
    n1 -->|"1 tx · 97,71 MAD"| n2
    n2 -->|"1 tx · 3 633,42 MAD"| n0
    classDef focus fill:#134E4A,stroke:#0F766E,color:#FFFFFF,stroke-width:2px
    classDef wallet fill:#EFF6FF,stroke:#2563EB,color:#172554,stroke-width:1.5px
```

Pour retrouver le sens du parcours, suivre les couples `src` → `dst` de `edges`.
Trier les identifiants de `members` ferait partir le premier virement vers `W-16501`, alors que le destinataire est `W-18138`.

## 2. Contrat de lecture

Le [contrat Spark](../../../graph/graphframes/graph_analysis_contract.py) définit les sept colonnes ci-dessous.
Lire la **racine** du jeu Parquet avec la découverte des partitions Hive. Le nom du dossier, par exemple
`anomaly_type=collector/`, fournit la colonne de partition.

| Colonne | Type Spark | Interprétation |
| --- | --- | --- |
| `anomaly_type` | `string` | Type de signalement, parmi les trois valeurs du tableau de résultats |
| `entity_id` | `string` | Collecteur, appareil ou premier portefeuille du cycle canonique |
| `members` | `array<string>` | Identifiants distincts et triés des payeurs, des utilisateurs de l’appareil ou des trois participants au cycle |
| `edges` | `array<struct<…>>` | Arêtes orientées et agrégées qui justifient la détection |
| `score` | `double` | Rapport entre la mesure et son seuil, fini et ≥ 1. Comparer les scores au sein d’un même type |
| `rule_version` | `string` | Version des règles appliquées, ici `us27-v1` |
| `detected_at` | `timestamp` | Première observation par l’export Gold, en UTC à la microseconde, conservée à la réexécution |

Une arête contient `src`, `dst` et `relation` de type `string`, `tx_count` de type `bigint` et `total_mad` de type `decimal(28,2)`.
Pour `TRANSFERS_TO`, additionner directement les montants déjà cumulés des virements P2P terminés.
Pour `USES_DEVICE`, compter les utilisations et utiliser la valeur 0,00 MAD.

### PySpark

Avec une session `spark` configurée pour MinIO via S3A et la racine du projet dans le chemin Python,
le lecteur contrôle les noms et les types puis rétablit l’ordre des colonnes.

```python
from graph.graphframes.graph_analysis_contract import read_graph_analysis
from graph.graphframes.us28_mermaid import render_mermaid

signals = read_graph_analysis(spark)
signals.groupBy("anomaly_type").count().orderBy("anomaly_type").show()

cycle = signals.where(
    "anomaly_type = 'transfer_cycle' AND entity_id = 'W-13087'"
).first()
if cycle is not None:
    print(render_mermaid(cycle.asDict(recursive=True), max_nodes=6))
```

### PyArrow pour le dashboard

Avec un objet `minio_fs` de type `pyarrow.fs.S3FileSystem` déjà configuré pour MinIO,
indiquer le bucket et le préfixe sans le protocole `s3a://`. Ce filtre lit la partition des deux cycles.

```python
import pyarrow.dataset as ds

dataset = ds.dataset(
    "lake/gold/graph_analysis",
    filesystem=minio_fs,
    format="parquet",
    partitioning="hive",
)
cycles = dataset.to_table(filter=ds.field("anomaly_type") == "transfer_cycle")
print(cycles.num_rows)
```

## 3. Reproduire et contrôler l’export

Depuis la racine du dépôt, utiliser Docker Compose avec les identifiants MinIO du projet, le bucket `lake`
et le graphe Silver de l’US-23. Le [lanceur](../../../graph/run_us28.ps1) soumet le traitement à Spark 3.5.7
sur `spark://spark-master:7077`.

```powershell
docker compose up -d minio spark-master spark-worker-1 spark-worker-2 jupyter
powershell -NoProfile -ExecutionPolicy Bypass -File .\graph\run_us28.ps1 -Action check
```

L’[exporteur](../../../graph/graphframes/run_us28_export.py) lit les arêtes dans `s3a://lake/silver/graph/edges/`
et cherche les signalements dans `s3a://lake/gold/graph_anomalies/signals/`.
Lors de l’exécution documentée, ce second chemin était absent. Spark a donc relu les sommets dans
`s3a://lake/silver/graph/vertices/` et exécuté les règles US-27 avec GraphFrames sans écrire dans les sorties US-27.

Le contrôle `check` prépare les lignes en mémoire. Il exige les effectifs de ST-27-03 (1 collecteur, 1 appareil, 2 cycles),
l’unicité de `(anomaly_type, entity_id, members)` et la concordance avec les arêtes Silver.
Il refuse un cycle incomplet ou de sens ambigu. Ces effectifs sont propres à l’historique de référence.

**Première publication.** Si le contrôle réussit et affiche `Target exists: False`, créer Gold une seule fois.
La commande refuse une destination existante.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\graph\run_us28.ps1 -Action publish
```

**Vérification de l’idempotence.** Sur une destination existante, `replay` reprend l’horodatage initial et compare
les sept valeurs de chaque ligne avant de réécrire. Toute différence interrompt l’opération avant le remplacement.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\graph\run_us28.ps1 -Action replay
```

Après chaque écriture, Spark contrôle les fichiers Parquet, les trois partitions, les types et le contenu relu.
La seconde exécution a affiché `IDEMPOTENCE OK`. Cette garantie porte sur les données. Les noms de fichiers peuvent changer.
Le remplacement complet en mode `overwrite` sur S3A n’est pas atomique. Éviter les écritures concurrentes.

## 4. Afficher les quatre sous-graphes

Copier le code dans le conteneur Jupyter. Le dossier des notebooks est déjà monté par Compose.

```powershell
docker compose exec -T jupyter mkdir -p /tmp/sahlpay-us28/graph
docker compose cp ./graph/. jupyter:/tmp/sahlpay-us28/graph/
```

Dans [JupyterLab](http://localhost:8888), ouvrir [us28_sous_graphes.ipynb](../../../notebooks/us28_sous_graphes.ipynb)
avec un noyau neuf. Choisir `SOURCE = "gold"` et `MAX_NODES = 6`, puis exécuter toutes les cellules.
Le notebook lit MinIO avec Spark en mode `local[2]` et interrompt la collecte au-delà de 100 signalements.
Pour une démonstration hors connexion, `SOURCE = "fixture"` charge les [trois exemples réduits](us-28-subgraphs.md) sans Spark.

Le [générateur Mermaid](../../../graph/graphframes/us28_mermaid.py) compte le centre dans la limite de six nœuds.
Il affiche donc 5 utilisateurs sur 16 et 5 payeurs sur 40, classés par nombre d’opérations décroissant,
puis par montant décroissant et identifiant croissant. Les totaux portent sur tous les membres.
Chaque triangle reste entier. Augmenter `MAX_NODES` pour voir davantage de voisins.

## 5. Tests et preuves d’exécution

En local, utiliser Python avec PySpark 3.5.7 et le JDK 17 pour les tests Spark. Les tests Mermaid utilisent uniquement Python.
La dernière commande vérifie le [jeu réduit](../../../graph/fixtures/us28/README.md) dans un préfixe MinIO isolé
`s3a://lake/_tests/us28/<uuid>/graph_analysis/` avec une ligne par type. Elle laisse Gold intact.

```powershell
python -m unittest discover -s graph/tests -p "test_us28_graph_analysis.py" -v
python -m unittest discover -s graph/tests -p "test_us28_export.py" -v
python -m unittest discover -s graph/tests -p "test_us28_mermaid.py" -v
powershell -NoProfile -ExecutionPolicy Bypass -File .\graph\run_us28_contract.ps1
```

| Étape | Ce que montrent les captures |
| --- | --- |
| ST-28-01 | [5 tests du contrat et relecture des 3 lignes](../../screenshots/epic-06/us-28/01-contract-tests.png) · [Partitions de test dans MinIO](../../screenshots/epic-06/us-28/02-minio-test-partitions.png) |
| ST-28-02 | [Publication des 4 signalements](../../screenshots/epic-06/us-28/03-gold-export.png) · [Partitions Gold](../../screenshots/epic-06/us-28/04-minio-gold-partitions.png) · [Réexécution à contenu identique](../../screenshots/epic-06/us-28/05-export-idempotence.png) |
| ST-28-03 | [10 tests Mermaid](../../screenshots/epic-06/us-28/06-mermaid-tests.png) · [Appareil partagé](../../screenshots/epic-06/us-28/07-shared-device.png) · [Collecteur](../../screenshots/epic-06/us-28/08-collector.png) · [Deux cycles orientés](../../screenshots/epic-06/us-28/09-transfer-cycles.png) |
