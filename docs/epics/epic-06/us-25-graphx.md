# US-25 — Analyses GraphX en Scala

## Chargement du graphe

Depuis la racine du dépôt, démarrer Spark et MinIO. Le lanceur utilise
`spark-shell --master spark://spark-master:7077` dans un conteneur éphémère
basé sur le service Jupyter. Les identifiants MinIO proviennent de Docker Compose.

```powershell
docker compose up -d minio spark-master spark-worker-1 spark-worker-2
powershell -NoProfile -File .\graph\run_us25.ps1 -Source fixture
powershell -NoProfile -File .\graph\run_us25.ps1 -Source parquet
```

Le [chargeur](../../../graph/graphx/us25_load_graph.scala) reprend les identifiants
`vid` de l’US-23. Chaque sommet porte son identifiant métier et son type.
Chaque arête porte la relation, le nombre de transactions et le montant en MAD.
Les commandes de chargement lisent les données sans les modifier.

| Source | Sommets attendus | Arêtes attendues |
|---|---:|---:|
| [Jeu de référence US-23](../../../graph/fixtures/us23/README.md) | 26 | 21 |
| [Graphe complet](../../screenshots/epic-06/us-25/01-graphx-full-graph.png) dans `s3a://lake/silver/graph/` | 20 317 | 37 950 |

## Degrés des sommets

Le [calcul Scala](../../../graph/graphx/us25_degrees.scala) applique
`inDegrees`, `outDegrees` et `degrees` aux arêtes orientées, toutes relations
confondues. Une arête agrégée compte une fois, quel que soit son `tx_count`.
La jointure à gauche sur tous les sommets conserve les sommets isolés.
Le classement trie par degré décroissant puis par identifiant métier croissant.

### Vérification manuelle sur la fixture

```powershell
powershell -NoProfile -File .\graph\run_us25.ps1 -Source fixture -Task degrees
```

1. Vérifier `US-25 LOAD OK`, puis les sommes des degrés entrants (21),
   sortants (21) et totaux (42). Chaque arête contribue aux deux extrémités.
2. Vérifier `US-23 expected degrees: 26/26 OK`. Le script compare les trois
   degrés de chaque identifiant à la section `degrees` des
   [valeurs de référence](../../../graph/fixtures/us23/expected_metrics.json).
   Par exemple, `W-88101` reçoit une arête et en émet deux. Le sommet
   isolé `M-005` a des degrés entrant, sortant et total égaux à zéro.
3. Dans la console MinIO, ouvrir `lake/_tests/us25/degrees/` et vérifier les
   fichiers Parquet. Chaque exécution sur la fixture remplace cette sortie de test.
4. Vérifier `Parquet read-back OK` puis `US-25 DEGREES OK`. La relecture contrôle
   les types et compare toutes les lignes dans les deux sens avec `exceptAll`.

Le Parquet contient `id`, `vid`, `vertex_type`, `in_degree`, `out_degree`
et `degree`. L’ordre affiché en console se reconstruit en triant ces lignes.

### Exécution sur le graphe complet

La commande suivante publie les résultats dans
`s3a://lake/gold/graph_metrics/graphx/degrees/`. Elle échoue si la destination
existe déjà. La vérification sur la fixture suffit pour ST-25-02.

```powershell
powershell -NoProfile -File .\graph\run_us25.ps1 -Source parquet -Task degrees
```
