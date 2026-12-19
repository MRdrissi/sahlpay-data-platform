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

L’application `app-20261219165247-0004` a validé les 26 sommets et les
sommes 21, 21 et 42 sur le cluster Spark 3.5.7. Voir le
[classement et le contrôle Spark](../../screenshots/epic-06/us-25/02-graphx-degrees.png)
et les [fichiers dans MinIO](../../screenshots/epic-06/us-25/03-minio-degrees.png).

Le Parquet contient `id`, `vid`, `vertex_type`, `in_degree`, `out_degree`
et `degree`. L’ordre affiché en console se reconstruit en triant ces lignes.

### Exécution sur le graphe complet

La commande suivante publie les résultats dans
`s3a://lake/gold/graph_metrics/graphx/degrees/`. Elle échoue si la destination
existe déjà. La vérification sur la fixture suffit pour ST-25-02.

```powershell
powershell -NoProfile -File .\graph\run_us25.ps1 -Source parquet -Task degrees
```

## Composantes connexes

Le [module Scala](../../../graph/graphx/us25_components.scala) applique
`connectedComponents()` à toutes les arêtes du graphe US-23. Deux sommets
appartiennent à la même composante si un chemin les relie en ignorant le
sens des arêtes. Un commerçant isolé forme à lui seul une composante.

Chaque ligne conserve `id`, `vid` et `vertex_type`. La colonne `component_id`
contient le plus petit `vid` de la composante. La colonne `component_size`
compte ses sommets. Ces deux colonnes sont de type `BIGINT`.

### Vérification manuelle sur la fixture

Depuis la racine du dépôt, avec Spark et MinIO démarrés, exécuter la commande suivante.

```powershell
powershell -NoProfile -File .\graph\run_us25.ps1 -Source fixture -Task components
```

1. Vérifier les 26 sommets, 21 arêtes et 6 composantes. Les tailles triées
   sont 7, 7, 6, 3, 2 et 1.
2. Repérer `US-23 expected memberships: 26/26 OK`. Le contrôle compare
   l’affectation de chaque sommet aux groupes de la section
   `connected_components` du [jeu de référence](../../../graph/fixtures/us23/expected_metrics.json).
   Deux groupes peuvent avoir la même taille et des membres différents.
3. Comparer les sommets des scénarios injectés au tableau ci-dessous.
4. Vérifier les fichiers Parquet dans `lake/_tests/us25/components/` sur MinIO.
   La relance remplace uniquement cette sortie de test. Le script vérifie le
   schéma et les lignes dans les deux sens après relecture. La console doit
   afficher `Parquet read-back OK` puis `US-25 COMPONENTS OK`.

| Scénario de référence | Sommet(s) | Identifiant de composante | Taille |
|---|---|---:|---:|
| Appareil partagé | `D-FRAUD-SHARED-000` | 12049942457262630 | 7 |
| Cycle de transferts | `W-88101`, `W-88102`, `W-88103` | 62103300213161084 | 6 |
| Portefeuille collecteur | `W-88999` | 491247619914239558 | 7 |

L’application `app-20261219170303-0005` a confirmé les 26 affectations sur
le cluster puis relu le Parquet dans MinIO. Voir les
[composantes calculées](../../screenshots/epic-06/us-25/04-graphx-components.png)
et les [fichiers Parquet](../../screenshots/epic-06/us-25/05-minio-components.png).

Le cycle appartient à une composante de six sommets car chaque portefeuille
est aussi relié à son appareil. La présence dans une même composante ne suffit
pas à conclure à une fraude.

### Exécution sur le graphe complet

Pour la validation finale de l’US-25, utiliser `-Source parquet -Task components`.
Cette commande écrit dans `s3a://lake/gold/graph_metrics/graphx/components/`
et s’arrête si cette destination existe déjà. Les tailles de référence
ci-dessus concernent uniquement la fixture.

## PageRank

Le [module PageRank](../../../graph/graphx/us25_pagerank.scala) utilise
`graph.pageRank(tol)` sur les arêtes orientées de l’US-23. Un sommet transmet
sa contribution à parts égales à ses voisins sortants. Les montants et les
volumes de transactions ne pondèrent pas les arêtes. Le score mesure la place
du sommet dans le réseau. Il ne représente pas une probabilité de fraude.

### Vérification manuelle sur la fixture

Depuis la racine du dépôt, avec Spark et MinIO démarrés, exécuter la commande suivante.

```powershell
powershell -NoProfile -File .\graph\run_us25.ps1 -Source fixture -Task pagerank -Tolerance 0.0001
```

1. Vérifier `Vertices=26`, `Edges=21` et `Tolerance=1.0E-4`. Sur cette fixture,
   Spark 3.5.7 termine en 9 itérations avec ce réglage.
2. Vérifier `US-23 fixture top 2 OK`. L’appareil `D-FRAUD-SHARED-000` et le
   portefeuille collecteur `W-88999` arrivent en tête à égalité, avec un
   score de 1,588654 à six décimales. Chacun reçoit trois liens de
   portefeuilles qui possèdent chacun deux arêtes sortantes. Le tri utilise
   le score décroissant en pleine précision, puis l’identifiant croissant.
3. Ouvrir `lake/_tests/us25/pagerank/` dans MinIO et vérifier les fichiers
   Parquet. Une nouvelle exécution sur la fixture remplace cette sortie de test.
4. Vérifier `Parquet read-back OK` et `US-25 PAGERANK OK`. Le script vérifie
   l’unicité et la couverture des sommets, les scores positifs, leur somme
   normalisée au nombre de sommets, puis le schéma et l’égalité des données
   avant et après écriture. Le Parquet conserve les colonnes `id`, `vid`,
   `vertex_type`, `pagerank`, `tolerance` et `iterations`.

### Tolérance et mesure des itérations

La tolérance vaut 0,0001 par défaut. Un sommet propage une variation de score
si elle dépasse ce seuil. Pour permettre la première propagation, le lanceur
accepte les tolérances strictement positives inférieures à 0,15, la probabilité
de redémarrage par défaut. Avec `-Tolerance 0.001`, la même fixture demande
6 itérations. Le nombre de tours dépend du graphe et du seuil.

Le compteur relève les indices successifs émis par Pregel sur le thread du
pilote pendant l’appel à PageRank. Il exclut l’initialisation. Le module restaure
la configuration du journal après le calcul et interrompt l’export si la
séquence manque ou comporte un trou. Ce mécanisme dépend du format des
journaux de Spark 3.5.7. Lors d’une mise à niveau, vérifier le compteur sur
la fixture avec les deux tolérances.

### Exécution sur le graphe complet

Pour la validation finale de l’US-25, utiliser `-Source parquet -Task pagerank`.
L’écriture dans `s3a://lake/gold/graph_metrics/graphx/pagerank/` s’arrête si
le chemin existe déjà. Le contrôle des deux premiers sommets s’applique
uniquement à la fixture.

### Références techniques

- [PageRank de GraphX, Spark 3.5.7](https://github.com/apache/spark/blob/v3.5.7/graphx/src/main/scala/org/apache/spark/graphx/lib/PageRank.scala)
- [Boucle de Pregel, Spark 3.5.7](https://github.com/apache/spark/blob/v3.5.7/graphx/src/main/scala/org/apache/spark/graphx/Pregel.scala)
