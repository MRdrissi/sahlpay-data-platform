# US-26 — Comparaison GraphX et GraphFrames sur un même sous-graphe

**EPIC-06 · Graph Analytics · SBD-33**

GraphFrames ([US-24](us-24-graphframes.md)) et GraphX ([US-25](us-25-graphx.md))
calculent les degrés, les composantes connexes et le PageRank du graphe de l’US-23.
Cette US vérifie que les deux moteurs donnent les mêmes résultats sur le même
sous-graphe, puis compare leurs durées avec le protocole de l’US-13.

## 1. Objectif

```mermaid
flowchart LR
    G["Graphe US-23<br/>20 317 sommets · 37 950 arêtes"] -->|"ST-26-01<br/>extraction déterministe"| S["Sous-graphe commun<br/>3 946 · 7 983"]
    S -->|"empreinte PySpark = Scala"| S
    S --> GF["ST-26-02 · GraphFrames<br/>Python · DataFrame"]
    S --> GX["ST-26-03 · GraphX<br/>Scala · RDD"]
    GF --> E["Exports Parquet<br/>résultats + durées"]
    GX --> E
    E -->|"ST-26-04"| C["Équivalence<br/>médianes · synthèse"]
```

Les deux moteurs lisent les mêmes fichiers Parquet, avec les mêmes ressources
et les mêmes règles de mesure. Leurs sorties ont le même schéma.

## 2. Livrables

| Sous-tâche | Fichiers | Rôle |
|---|---|---|
| ST-26-01 · SBD-163 | [us26_subgraph.py](../../../graph/graphframes/us26_subgraph.py), [run_us26_subgraph.py](../../../graph/graphframes/run_us26_subgraph.py), [us26_fingerprint.scala](../../../graph/graphx/us26_fingerprint.scala) | Extraction, publication et empreinte du sous-graphe. Protocole de mesure et format des exports |
| ST-26-02 · SBD-164 | [us26_graphframes.py](../../../graph/graphframes/us26_graphframes.py), [run_us26_graphframes.py](../../../graph/graphframes/run_us26_graphframes.py) | Mesure GraphFrames et export |
| ST-26-03 · SBD-165 | [us26_graphx.scala](../../../graph/graphx/us26_graphx.scala) | Mesure GraphX avec les fonctions `compute` de l’US-25 et export |
| ST-26-04 · SBD-166 | [us26_compare.py](../../../graph/graphframes/us26_compare.py), [run_us26_compare.py](../../../graph/graphframes/run_us26_compare.py) | Équivalence des exports et synthèse des durées |
| Lanceur | [run_us26.ps1](../../../graph/run_us26.ps1) | Actions `check`, `publish`, `verify`, `graphframes`, `graphx`, `compare`, `show` |
| Tests | [test_us26_subgraph.py](../../../graph/tests/test_us26_subgraph.py), [test_us26_graphframes.py](../../../graph/tests/test_us26_graphframes.py), [test_us26_compare.py](../../../graph/tests/test_us26_compare.py) | 23 tests sur le jeu réduit de l’US-23 et sur des cas construits |

### Sous-graphe commun

La règle est déterministe et ne tire aucun échantillon au hasard.

1. **Noyau** : les sommets suspects `D-FRAUD-SHARED-000`, `W-88101`, `W-88102`,
   `W-88103`, `W-88999` et leur voisinage à 2 sauts, sens des arêtes ignoré.
2. **Échantillon fixe** : les portefeuilles dont `pmod(vid, 10) = 0`, avec leurs
   voisins directs. `vid` provient déjà d’un SHA-256, ce qui répartit l’échantillon
   sur tout le graphe.
3. **Sous-graphe induit** : toutes les arêtes dont les deux extrémités sont retenues.
   Les colonnes restent celles du contrat de l’US-23.

Le voisinage à 2 sauts seul compte environ 230 sommets. L’échantillon porte le
sous-graphe à 3 946 sommets et 7 983 arêtes, une taille suffisante pour mesurer.

L’empreinte réunit les effectifs et le SHA-256 des identifiants triés et des clés
`src|dst|relation` triées. Elle utilise `sha2`, `array_sort`, `collect_list` et
`concat_ws`, des fonctions identiques en Python et en Scala.

### Protocole de mesure (US-13)

| Règle | Application |
|---|---|
| Même entrée | `s3a://lake/gold/graph_comparison/subgraph/`, même empreinte de chaque côté |
| Mêmes ressources | `spark://spark-master:7077`, 2 workers, 4 cœurs, 1 Go par executor, vérifiés au démarrage |
| Même cache | Sommets et arêtes mis en cache et matérialisés avant toute mesure |
| Échauffement | 1 exécution non mesurée par algorithme |
| Mesures | 5 répétitions terminées par `collect()`, chronométrées par `perf_counter` ou `System.nanoTime` |
| Statistique | Médiane |
| Paramètres | PageRank non pondéré, probabilité de redémarrage 0,15, tolérance 0,0001 |

### Format commun des exports

| Chemin dans `s3a://lake/gold/graph_comparison/` | Colonnes |
|---|---|
| `<moteur>/degrees/` | `id`, `vid`, `vertex_type`, `in_degree`, `out_degree`, `degree` (BIGINT) |
| `<moteur>/components/` | `id`, `vid`, `vertex_type`, `component_id`, `component_size` (BIGINT) |
| `<moteur>/pagerank/` | `id`, `vid`, `vertex_type`, `pagerank` (DOUBLE) |
| `timings/<moteur>/` | `engine`, `algorithm`, `repetition`, `seconds`, `vertices`, `edges`, `application_id` |
| `summary/` | Médianes par algorithme et par moteur, rapport GraphFrames / GraphX |

`<moteur>` vaut `graphframes` ou `graphx`. GraphFrames numérote les composantes
à sa façon. Son export remplace ce numéro par le plus petit `vid` du groupe,
la convention de GraphX.

## 3. Utilisation

Depuis la racine du dépôt, avec Spark et MinIO démarrés. Le graphe de l’US-23
doit être publié dans `s3a://lake/silver/graph/` (`.\graph\run_us23.ps1 -Action publish`).

```powershell
# Tests automatiques sur le jeu réduit (23 tests)
docker compose run --rm -T --no-deps `
    --volume "${PWD}/graph:/home/spark/graph:ro" `
    --workdir /home/spark `
    jupyter python3 -m unittest -v `
    graph.tests.test_us26_subgraph graph.tests.test_us26_graphframes graph.tests.test_us26_compare

# ST-26-01 · extraire, publier puis vérifier le sous-graphe
.\graph\run_us26.ps1 -Action check
.\graph\run_us26.ps1 -Action publish
.\graph\run_us26.ps1 -Action verify

# ST-26-02 et ST-26-03 · mesurer chaque moteur
.\graph\run_us26.ps1 -Action graphframes
.\graph\run_us26.ps1 -Action graphx

# ST-26-04 · comparer
.\graph\run_us26.ps1 -Action compare
```

`publish` refuse de remplacer un sous-graphe existant. `graphframes` et `graphx`
refusent de remplacer une mesure existante, sauf avec `-Overwrite`.
Après une nouvelle mesure, relancer `compare`. Pour réafficher une mesure déjà
enregistrée sans la refaire, utiliser `-Action show -Engine graphframes` ou
`-Action show -Engine graphx`.

`graphx` démarre `spark-shell` avec `US25_FULL=1`. Les scripts de l’US-25
définissent alors leurs objets sans écrire dans `s3a://lake/gold/graph_metrics/graphx/`.

## 4. Validation

Exécution du 19/12/2026 sur le cluster Spark 3.5.7 (applications
`app-20261219184035-0009` pour l’empreinte Scala, `app-20261219185125-0010` pour
GraphFrames et `app-20261219190050-0011` pour GraphX).

### Même sous-graphe

| Lecture | Sommets | Arêtes | SHA-256 des sommets | SHA-256 des arêtes |
|---|---:|---:|---|---|
| PySpark | 3 946 | 7 983 | `dfd99e8e…c98769` | `669941d2…462cb1f` |
| Scala | 3 946 | 7 983 | `dfd99e8e…c98769` | `669941d2…462cb1f` |

Le sous-graphe compte 2 630 portefeuilles, 1 016 appareils et 300 commerçants.
Il contient 4 830 arêtes `PAYS_MERCHANT`, 2 122 `TRANSFERS_TO` et 1 031 `USES_DEVICE`.

### Équivalence des résultats

| Algorithme | Règle | Sommets comparés | Écarts | Résultat |
|---|---|---:|---:|---|
| Degrés | Égalité exacte des trois degrés | 3 946 | 0 | Somme des degrés 15 966 = 2 × 7 983 |
| Composantes connexes | Même `component_id` pour chaque sommet | 3 946 | 0 | Même partition : 27 composantes, les plus grandes de 3 810, 81 et 6 sommets |
| PageRank | Écart absolu ≤ 1e-6 et même top 10 | 3 946 | 0 | Écart maximal 8,9e-15. `W-88999` en tête avec 10,667662 |

Les 27 composantes ont aussi été retrouvées par un calcul union-find indépendant
sur le même sous-graphe. Le portefeuille collecteur `W-88999` arrive en tête du
PageRank dans les deux moteurs.

### Durées médianes

| Algorithme | GraphFrames (s) | GraphX (s) | GraphFrames / GraphX |
|---|---:|---:|---:|
| Degrés | 1,349 | 0,665 | 2,03 |
| Composantes connexes | 9,707 | 3,205 | 3,03 |
| PageRank | 2,694 | 2,449 | 1,10 |

Chaque médiane porte sur 5 mesures après un échauffement.

### Facteurs explicatifs

| Algorithme | GraphFrames | GraphX | Effet mesuré |
|---|---|---|---|
| Degrés | Trois agrégations de DataFrame (`inDegrees`, `outDegrees`, `degrees`), trois jointures avec la table des sommets, planification Catalyst. Le plan est construit depuis Python par Py4J | Comptage sur les partitions d’arêtes, jointures sur des `VertexRDD` déjà indexés, dans la JVM | GraphX 2 fois plus rapide. Sur un petit graphe, les coûts fixes de planification dominent |
| Composantes connexes | Algorithme propre à GraphFrames : itérations de jointures de DataFrames, avec un checkpoint dans MinIO tous les 2 tours pour couper la lignée | Propagation du plus petit identifiant par Pregel, en mémoire, sur les RDD | GraphX 3 fois plus rapide. Les jointures répétées et les écritures de checkpoint coûtent le plus |
| PageRank | Appelle le PageRank de GraphX après conversion des identifiants texte en Long, puis reconvertit le résultat | `pageRank(tol)` directement sur les identifiants Long | Écart de 10 %. Seule la conversion des identifiants s’ajoute. Les scores sont identiques à 1e-14 près |

Le langage pilote n’exécute pas les calculs. Dans les deux cas, ils tournent dans
la JVM des executors. Python ajoute un coût de pilotage par appel, mais aucune UDF
n’est exécutée en Python. L’écart vient surtout de l’API de calcul : plans
DataFrame et jointures d’un côté, structures de graphe RDD optimisées de l’autre.

### Ergonomie

| Critère | GraphFrames | GraphX |
|---|---|---|
| Langage | Python ou Scala | Scala ou Java |
| Identifiants | Texte métier (`W-88001`) | `Long` obligatoire, d’où le `vid` de l’US-23 |
| Données | DataFrames, SQL, Parquet direct | RDD, conversion vers et depuis les DataFrames |
| Recherche de motifs | `find()` (appareils partagés, cycles de l’US-24) | Absente, à écrire avec Pregel ou des jointures |
| Exécution dans le projet | `spark-submit`, tests `unittest` | `spark-shell`, sans outil de build |
| Composantes connexes | Exige `setCheckpointDir` | Aucun réglage |

GraphX convient aux algorithmes itératifs sur de gros graphes. GraphFrames reste
plus simple pour l’exploration en Python, les motifs et l’intégration avec Spark SQL.
Le projet utilise donc GraphFrames pour la détection de motifs (US-24) et peut
s’appuyer sur GraphX pour les composantes et le PageRank (US-25).

### Captures

| N° | Contenu |
|---|---|
| [01](../../screenshots/epic-06/us-26/01-same-subgraph.png) | Empreintes PySpark et Scala identiques (`verify`) |
| [02](../../screenshots/epic-06/us-26/02-graphframes-timings.png) | Mesures GraphFrames enregistrées (`show -Engine graphframes`) |
| [03](../../screenshots/epic-06/us-26/03-graphx-timings.png) | Mesures GraphX enregistrées (`show -Engine graphx`) |
| [04](../../screenshots/epic-06/us-26/04-equivalence-medians.png) | Équivalence et médianes (`compare`) |
| [05](../../screenshots/epic-06/us-26/05-minio-comparison.png) | Exports dans MinIO |

## 5. Limites et réutilisation

- Les durées valent pour ce cluster local et ce sous-graphe de 8 000 arêtes.
  Sur un graphe plus grand, les coûts fixes pèsent moins et l’écart peut changer.
- Le sous-graphe garde les arêtes agrégées de l’US-23. Une arête compte une fois,
  quel que soit son `tx_count`, et le PageRank n’est pas pondéré.
- Pour comparer sur un autre sous-graphe, modifier `SEED_IDS`, `HOPS` ou
  `SAMPLE_MODULO` dans `us26_subgraph.py`, supprimer le sous-graphe publié puis
  relancer toute la chaîne. L’empreinte change avec la règle.
- Les fonctions de `us26_compare.py` comparent n’importe quels exports au même
  format. L’US-27 peut s’en servir pour vérifier ses propres sorties de graphe.
