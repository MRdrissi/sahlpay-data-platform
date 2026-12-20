# US-23 — Graphe des portefeuilles, appareils et commerçants

**EPIC-06 · Graph Analytics · SBD-30 · ST-23-01 à ST-23-04**

À partir des **49 000 événements Silver** de l’[US-12](../epic-03/us-12-silver-parquet.md),
Spark construit un graphe orienté de **20 317 sommets** et **37 950 arêtes**.
Les deux tables Parquet publiées dans MinIO conservent les identifiants métier
pour GraphFrames et leurs équivalents numériques pour GraphX.

## 1. Modèle du graphe

```mermaid
flowchart LR
    P(("Portefeuille payeur"))
    D["Appareil"]
    M["Commerçant"]
    B(("Portefeuille bénéficiaire"))
    P -->|USES_DEVICE| D
    P -->|PAYS_MERCHANT| M
    P -->|TRANSFERS_TO| B
```

Le payeur et le bénéficiaire d’un transfert appartiennent au même type
`wallet`. Un portefeuille présent dans les deux rôles conserve un seul sommet.

| Relation | Origine → destination | Événements retenus | Montant comptabilisé |
|---|---|---|---|
| `USES_DEVICE` | `payer_wallet` → `device_id` | Tous les statuts | 0 MAD |
| `PAYS_MERCHANT` | `payer_wallet` → `payee_id` | P2M avec statut `COMPLETED` | Somme des paiements |
| `TRANSFERS_TO` | `payer_wallet` → `payee_id` | P2P avec statut `COMPLETED` | Somme des transferts |

La fonction [`build_graph(silver_df)`](../../../graph/graphframes/graph_builder.py)
extrait d’abord tous les identifiants distincts, quel que soit le statut.
Un commerçant dont le seul paiement a été rejeté reste donc visible comme
sommet isolé. Spark regroupe ensuite les événements par **`(src, dst, relation)`**.
Deux transferts de A vers B alimentent une seule arête. Un transfert de B vers A
alimente une autre arête.

Dans le [jeu de référence](../../../graph/fixtures/us23/README.md), le paiement
`TX-0000000011` passe de `AUTHORIZED` à `COMPLETED`. Les deux événements
comptent pour l’utilisation de l’appareil. Seul le second contribue aux
paiements, pour **80 MAD**.

## 2. Contrat des tables

Le [contrat PySpark](../../../graph/graphframes/graph_contract.py) centralise
les schémas, les chemins et la conversion des identifiants.

| Rôle | Schéma | Chemin Parquet dans MinIO |
|---|---|---|
| Entrée en lecture seule | `SILVER_SCHEMA` | `s3a://lake/silver/transactions_history/` |
| Sommets | `VERTEX_SCHEMA` | `s3a://lake/silver/graph/vertices/` |
| Arêtes | `EDGE_SCHEMA` | `s3a://lake/silver/graph/edges/` |

### Sommets

| Colonne | Type Spark SQL | Signification |
|---|---|---|
| `id` | `STRING` | Identifiant métier unique utilisé par GraphFrames |
| `vid` | `BIGINT` | Identifiant numérique stable de type `Long` pour GraphX |
| `vertex_type` | `STRING` | `wallet` pour W-, `device` pour D-, `merchant` pour M- |

La fonction `stable_vid` convertit en entier les 15 premiers chiffres
hexadécimaux du SHA-256 de l’identifiant UTF-8, soit 60 bits. Le résultat
reste stable si l’ordre ou le partitionnement des lignes change. Une collision
reste possible. Le constructeur interrompt le traitement si un `vid` est nul
ou associé à plusieurs identifiants distincts.

### Arêtes

| Colonnes | Type Spark SQL | Signification |
|---|---|---|
| `src`, `dst` | `STRING` | Identifiants métier des sommets de départ et d’arrivée |
| `src_vid`, `dst_vid` | `BIGINT` | Valeurs de `vid` correspondantes |
| `relation` | `STRING` | Nature de la relation orientée |
| `tx_count` | `BIGINT` | Nombre d’événements regroupés sur cette arête |
| `total_mad` | `DECIMAL(28,2)` | Montant cumulé en dirhams |
| `first_seen`, `last_seen` | `TIMESTAMP` | Minimum et maximum de `event_time` en UTC |

## 3. Résultats observés sur le cluster

Le contrôle initial a trouvé **49 000 couples distincts** `(tx_id, status)`
pour 49 000 lignes. Les tableaux reprennent les résultats de la première
exécution de `check`.

| Type de sommet | Effectif |
|---|---:|
| `wallet` | 10 047 |
| `device` | 9 970 |
| `merchant` | 300 |
| **Total** | **20 317** |

| Relation | Arêtes | Somme de `tx_count` | Somme de `total_mad` (MAD) |
|---|---:|---:|---:|
| `USES_DEVICE` | 9 985 | 49 000 | 0,00 |
| `PAYS_MERCHANT` | 18 132 | 18 185 | 45 555 745,71 |
| `TRANSFERS_TO` | 9 833 | 10 431 | 24 388 063,15 |
| **Total** | **37 950** | **77 616** | **69 943 808,86** |

**Pourquoi 77 616 contributions pour 49 000 événements ?** Chaque événement
alimente une relation avec un appareil. Les 28 616 paiements et transferts
terminés alimentent aussi une relation financière. Le regroupement par
triplet ramène ces 77 616 contributions à 37 950 arêtes. Pour retrouver le
nombre d’événements Silver, il suffit de sommer `tx_count` sur `USES_DEVICE`.

Le contrôle vérifie aussi le type et la présence de l’appareil partagé
`D-FRAUD-SHARED-000`, des portefeuilles du cycle `W-88101`, `W-88102`,
`W-88103` et du collecteur `W-88999`. Ces identifiants permettent de retrouver
les scénarios simulés. La détection des motifs relève des analyses suivantes.

![Contrôle Spark des effectifs, des montants et des cinq identifiants](../../screenshots/epic-06/us-23/01-graph-validation.png)

## 4. Reproduire la validation

Exécuter les commandes PowerShell depuis la racine du dépôt. Les tests
locaux utilisent Java 17, PySpark 3.5.7 et pytest dans un environnement
Python activé. L’exécution distribuée utilise Docker Compose et les
identifiants MinIO définis dans `.env`. Le bucket `lake` doit déjà contenir
l’historique Silver de l’US-12.

### Tests locaux

```powershell
python -m pytest -q graph/tests/
```

Les 26 tests de l’US-23 se répartissent entre le
[contrat](../../../graph/tests/test_graph_contract.py) (12),
[la construction](../../../graph/tests/test_graph_builder.py) (10) et
[la publication](../../../graph/tests/test_us23_publication.py) (4).
Ils vérifient notamment les 26 sommets et 21 arêtes du jeu réduit,
l’absence d’arêtes orphelines, la stabilité des identifiants et le refus
d’une réécriture lorsque les données existantes diffèrent.

Avec `spark-shell` disponible, le [contrôle Scala](../../../graph/tests/check_us23_scala.scala)
vérifie aussi la lecture des trois fichiers JSONL et la correspondance des identifiants.

```powershell
spark-shell --master "local[2]" -i graph/tests/check_us23_scala.scala
```

### Contrôle distribué en lecture seule

```powershell
docker compose up -d minio spark-master spark-worker-1 spark-worker-2
docker compose ps -a
.\graph\run_us23.ps1 -Action check
```

Le [lanceur PowerShell](../../../graph/run_us23.ps1) démarre un conteneur
temporaire à partir du service Jupyter de [Docker Compose](../../../docker-compose.yaml).
Il monte `graph/` en lecture seule et soumet le
[traitement PySpark](../../../graph/graphframes/run_us23_graph.py) à
`spark://spark-master:7077`. La [configuration Spark](../../../infrastructure/spark/spark-defaults.conf)
fournit l’accès S3A à MinIO. Kafka n’intervient pas dans ce traitement batch.

Attendre `CHECK OK | no writes`, puis lire les deux valeurs `exists`.
Le contrôle reconstruit le graphe depuis Silver et indique si les chemins
existent. Il ne valide pas le contenu d’une publication antérieure.

| État des destinations | Action |
|---|---|
| Les deux chemins sont absents | Lancer `publish` pour la première publication |
| Les deux chemins existent | Lancer `replay` pour vérifier puis réécrire le même graphe |
| Un seul chemin existe | Examiner la publication partielle et les journaux avant toute nouvelle écriture |

### Première publication

```powershell
.\graph\run_us23.ps1 -Action publish
```

Le traitement refuse de remplacer une destination déjà présente. Après
écriture, Spark relit les deux tables Parquet et compare les noms et types
des colonnes, puis les lignes avec `exceptAll` dans les deux sens. Ce contrôle
détecte les lignes manquantes, supplémentaires ou dupliquées, même quand
l’effectif global est inchangé.

![Publication réussie et égalité des tables après relecture](../../screenshots/epic-06/us-23/02-graph-publication.png)

Dans la console MinIO, ouvrir le bucket `lake`, puis `silver/graph/`.
Les deux préfixes contiennent des fichiers de données `part-*` et le
marqueur `_SUCCESS`.

![Fichiers des sommets dans le préfixe vertices de MinIO](../../screenshots/epic-06/us-23/03-minio-vertices.png)

![Fichiers des arêtes dans le préfixe edges de MinIO](../../screenshots/epic-06/us-23/04-minio-edges.png)

### Réexécution et idempotence

```powershell
.\graph\run_us23.ps1 -Action replay
```

Le mode `replay` reconstruit le graphe et le compare aux deux tables
existantes avant toute écriture. Si elles correspondent, Spark les remplace
en mode `overwrite` puis répète la comparaison. Le résultat `IDEMPOTENCE OK`
confirme que les **20 317 sommets** et les **37 950 arêtes** ont conservé
les mêmes valeurs et multiplicités. Les noms des fichiers peuvent changer.

![Égalité avant et après réécriture des deux tables Parquet](../../screenshots/epic-06/us-23/05-graph-idempotence.png)

> **Limite de la publication.** Spark remplace les deux tables séparément.
> Une interruption entre les écritures peut laisser un graphe incomplet.
> Maintenir la source Silver stable et exécuter une seule publication à la fois.
