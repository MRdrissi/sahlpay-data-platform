# US-25 — Analyses GraphX en Scala

Le [lanceur PowerShell](../../../graph/run_us25.ps1) propose les contrôles
sur la fixture et une [validation complète](#validation-sur-le-graphe-complet)
depuis Silver vers Gold. Tous les calculs utilisent les identifiants
numériques stables définis dans l’[US-23](us-23-graph-model.md).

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

L’application `app-20261219171524-0006` a confirmé le classement en neuf
itérations sur la fixture, avec une tolérance de 0,0001. Voir le
[classement en console](../../screenshots/epic-06/us-25/06-graphx-pagerank.png)
et la [sortie MinIO](../../screenshots/epic-06/us-25/07-minio-pagerank.png).

### Références techniques

- [PageRank de GraphX, Spark 3.5.7](https://github.com/apache/spark/blob/v3.5.7/graphx/src/main/scala/org/apache/spark/graphx/lib/PageRank.scala)
- [Boucle de Pregel, Spark 3.5.7](https://github.com/apache/spark/blob/v3.5.7/graphx/src/main/scala/org/apache/spark/graphx/Pregel.scala)

## Validation sur le graphe complet

### Exécution depuis PowerShell

Les tables `vertices/` et `edges/` doivent être présentes sous
`s3a://lake/silver/graph/`. Depuis la racine du dépôt, lancer les services
et le traitement complet. Le pilote temporaire utilise l’image Jupyter du projet.

```powershell
docker compose up -d minio spark-master spark-worker-1 spark-worker-2
powershell -NoProfile -ExecutionPolicy Bypass -File .\graph\run_us25.ps1 -Source parquet -Task full -Tolerance 0.0001 -UiSeconds 120 -UpdateReport
```

Le lanceur démarre une seule application `spark-shell`. Elle charge le graphe
une fois, vérifie les 20 317 sommets et les 37 950 arêtes, puis exécute les
trois algorithmes avec deux cœurs par exécuteur et quatre cœurs au total.
Le [contrôle final](../../../graph/graphx/us25_full.scala) impose une ligne
par sommet dans chaque table, vérifie les métriques et relit le Parquet.

Pour reproduire le calcul directement dans un conteneur pilote configuré
comme le service Jupyter, monter le dossier `graph/` en lecture seule sous
`/home/spark/graph`, conserver les variables MinIO et le réseau Compose,
puis exécuter la commande suivante dans ce conteneur. Adapter le nom du
pilote à son nom DNS Docker. Les deux procédures sont équivalentes pour le calcul.

```bash
export US25_SOURCE=parquet US25_GRAPH_PATH=s3a://lake/silver/graph/
export US25_FULL=1 US25_TOLERANCE=0.0001
base=/home/spark/graph/graphx
/opt/spark/bin/spark-shell --master spark://spark-master:7077 \
  --name SahlPay-US25-GraphX --deploy-mode client \
  --executor-cores 2 --total-executor-cores 4 --executor-memory 1g \
  --conf spark.driver.host=sahlpay-us25-driver --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.sql.shuffle.partitions=4 \
  -i "$base/us25_load_graph.scala" -i "$base/us25_degrees.scala" \
  -i "$base/us25_components.scala" -i "$base/us25_pagerank.scala" \
  -i "$base/us25_full.scala"
```

### Sorties et relance

| Sous-dossier dans `s3a://lake/gold/graph_metrics/graphx/` | Colonnes après `id`, `vid` et `vertex_type` |
|---|---|
| `degrees/` | `in_degree`, `out_degree`, `degree` |
| `components/` | `component_id`, `component_size` |
| `pagerank/` | `pagerank`, `tolerance`, `iterations` |

Le mode `full` compare d’abord les tables existantes aux résultats calculés.
Il exige les mêmes types et les mêmes valeurs pour toutes les colonnes,
avec une exception pour le score PageRank déjà enregistré. L’ordre des
additions en virgule flottante peut varier entre exécuteurs. Le contrôle
accepte un écart absolu maximal de `1e-10` par score, bien inférieur au seuil
de propagation `1e-4`. La tolérance et le nombre d’itérations doivent rester
identiques. Le pilote réutilise les tables conformes, crée les tables
absentes et vérifie chaque nouvelle écriture avec `exceptAll` dans les deux
sens, sans tolérance numérique.
Les trois écritures Parquet sont indépendantes. Après une interruption,
relancer la même commande. En cas d’écart, vérifier le chemin signalé, la
version du graphe et la tolérance avant toute intervention. Aucun fichier
Gold existant n’est remplacé. En mode individuel, les tâches
`degrees`, `components` et `pagerank` avec `-Source parquet` exigent une
destination absente.

### Résultats de référence

Ces références proviennent d’une exécution Spark 3.5.7 sur une copie locale
du graphe US-23. Les deux classements sont indépendants. Les égalités sont
départagées par identifiant croissant.

| Position | Sommet par degré | Degré | Sommet par PageRank | Score |
|---:|---|---:|---|---:|
| 1 | M-085 | 82 | M-148 | 14,410081 |
| 2 | M-250 | 81 | M-215 | 14,393190 |
| 3 | M-018 | 79 | M-202 | 14,182273 |
| 4 | M-099 | 79 | M-254 | 14,020151 |
| 5 | M-223 | 78 | M-223 | 13,814122 |

Les degrés totalisent **75 900**, soit deux extrémités pour chacune des
37 950 arêtes. Le graphe comporte **243 composantes**. La plus grande
rassemble 19 756 sommets, soit environ 97,2 % du graphe. PageRank termine
en neuf itérations avec une tolérance de 0,0001. Le classement diffère de
celui de la fixture car le graphe complet contient des commerçants qui
reçoivent des liens de nombreux portefeuilles. Les scores sont arrondis à
six décimales pour l’affichage uniquement.

### Résultats du cluster Docker

Avec `-UpdateReport`, le lanceur insère le résumé de la session dans ce
bloc après validation des trois tables et fermeture du pilote.

<!-- US25:BEGIN -->
```text
===== ST-25-05 | GRAPHX FULL =====
Spark 3.5.7 | master=spark://spark-master:7077
Application: app-20261219172954-0007
Vertices=20317 | Edges=37950 | Sum of degrees=75900
Top degrees: M-085=82  M-250=81  M-018=79  M-099=79  M-223=78
Components=243 | Largest sizes=19756, 81, 6, 5, 4, 4
PageRank tolerance=1.0E-4 | Iterations=9
Top PageRank: M-148=14.410081  M-215=14.393190  M-202=14.182273  M-254=14.020151  M-223=13.814122
Gold: s3a://lake/gold/graph_metrics/graphx/
Parquet read-back: 3/3 OK | Created=3 | Reused=0
US-25 FULL VALIDATION OK
```
<!-- US25:END -->

### Captures de validation

Après `US-25 FULL VALIDATION OK`, le pilote attend 120 secondes.
Ouvrir [Spark UI](http://127.0.0.1:4050/jobs/) pendant ce délai.
Le port local 4050 est réservé à l’application temporaire. Si la session
est terminée, relancer la commande complète avec `-UiSeconds 300`.

- [Console](../../screenshots/epic-06/us-25/08-graphx-full-summary.png) — résumé du calcul, identifiant de l’application, classements et contrôles Parquet.
- [Spark UI](../../screenshots/epic-06/us-25/09-spark-ui-jobs.png) — nom de l’application, onglet Jobs et traitements terminés.
- [MinIO](../../screenshots/epic-06/us-25/10-minio-graphx-gold.png) — trois sous-dossiers dans `lake/gold/graph_metrics/graphx/`.

Attendre `US-25 REPORT UPDATED` dans PowerShell avant de vérifier le fichier
Markdown. Pour une relance sans capture, `-UiSeconds 0` désactive la pause et
la publication du port local.
