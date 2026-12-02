# US-13 — Plans d'exécution, Catalyst, jointures et comparaison RDD / DataFrame / SQL

## Objectif

Comprendre comment Spark exécute les analyses SahlPay et mesurer, selon un protocole équitable, l'écart entre les API RDD, DataFrame et Spark SQL :

- lire les quatre plans d'`explain(True)` et identifier les optimisations de Catalyst ;
- comparer `BroadcastHashJoin` et `SortMergeJoin` sur la jointure transactions–commerçants ;
- chronométrer les mêmes agrégations avec les trois API et expliquer les écarts.

Les implémentations analysées ne sont pas modifiées : RDD d'[US-07](../epic-02/us-07-analyses-rdd.md), DataFrame et SQL d'[US-10](us-10-structured-analytics.md), UDF et fonctions natives d'[US-11](us-11-amount-band.md).

## Livrables

| Module | Sous-tâche | Responsabilité |
|---|---|---|
| [`us13_benchmark.py`](../../../spark/batch/us13_benchmark.py) | ST-13-01 | Protocole de mesure commun : cache, échauffement, répétitions, médiane |
| [`us13_execution_plans.py`](../../../spark/batch/us13_execution_plans.py) | ST-13-02 | Extraction des quatre plans et détection des optimisations Catalyst |
| [`us13_join_strategies.py`](../../../spark/batch/us13_join_strategies.py) | ST-13-03 | Jointure `auto`, `broadcast` et `sort_merge`, shuffles et équivalence |
| [`us13_api_comparison.py`](../../../spark/batch/us13_api_comparison.py) | ST-13-04 | Mesure et égalité des résultats RDD / DataFrame / SQL |
| [Tests](../../../spark/batch/tests/) | — | `test_us13_benchmark.py`, `test_us13_execution_plans.py`, `test_us13_join_strategies.py`, `test_us13_api_comparison.py` |
| [Plans sauvegardés](us-13-plans/) | ST-13-02 | Texte complet d'`explain(True)` des quatre requêtes analysées |

### Protocole de benchmark (ST-13-01)

| Règle | Application |
|---|---|
| Même jeu de données | `s3a://lake/bronze/history/transactions_history.jsonl`, 50 000 événements, doublons compris |
| Mêmes règles métier | Celles d'US-07 : agrégation par ville, Top 5 P2M COMPLETED, arrondi au centime |
| Mêmes ressources | Cluster standalone, 2 executors de 2 cœurs et 1 Go, `spark.cores.max = 4`, une seule session active |
| Même politique de cache | Entrées mises en cache et matérialisées par `count()` avant toute mesure |
| Échauffement | 1 exécution non mesurée |
| Actions matérialisées | La fonction mesurée renvoie le résultat d'une action ; un DataFrame ou un RDD non évalué est refusé |
| Répétitions | 5 mesures avec `time.perf_counter`, statistique retenue : médiane |

## Utilisation

Préparer le Bronze et le référentiel selon [US-06](../epic-02/us-06-bronze-history.md) et [US-09](us-09-dataframe-loading.md). Depuis PowerShell, à la racine du projet, fermer les autres sessions Spark puis copier les modules :

```powershell
docker compose up -d
docker compose exec -T -u root jupyter rm -rf /tmp/batch
docker compose cp .\spark\batch jupyter:/tmp
$modules = "/tmp/batch/dataframe_loader.py,/tmp/batch/dataframe_analytics.py,/tmp/batch/sql_analytics.py,/tmp/batch/merchant_analytics.py,/tmp/batch/us07_rdd.py,/tmp/batch/us13_benchmark.py,/tmp/batch/us13_execution_plans.py,/tmp/batch/us13_join_strategies.py,/tmp/batch/us13_api_comparison.py"
```

### Tests (fixtures, mode local)

```powershell
foreach ($test in @("test_us13_benchmark.py", "test_us13_execution_plans.py", "test_us13_join_strategies.py", "test_us13_api_comparison.py")) {
    docker compose exec -T jupyter /opt/spark/bin/spark-submit `
      --master "local[2]" --conf spark.ui.showConsoleProgress=false `
      --py-files $modules "/tmp/batch/tests/$test"
    if ($LASTEXITCODE -ne 0) { throw "Test failed: $test" }
}
```

### Expériences (Bronze, cluster)

```powershell
foreach ($script in @("us13_benchmark.py", "us13_execution_plans.py", "us13_join_strategies.py", "us13_api_comparison.py")) {
    docker compose exec -T jupyter /opt/spark/bin/spark-submit `
      --master spark://spark-master:7077 --conf spark.driver.host=jupyter `
      --conf spark.ui.showConsoleProgress=false `
      --executor-cores 2 --total-executor-cores 4 --executor-memory 1g `
      --py-files $modules "/tmp/batch/$script"
}
docker compose cp jupyter:/tmp/us13-plans docs/epics/epic-03/us-13-plans
```

`us13_execution_plans.py` écrit les plans dans `/tmp/us13-plans` ; la dernière commande les recopie dans le dépôt.

## Validation

Mesures du 1er et du 2 décembre 2026, Spark 3.5.7, cluster du projet.

| Suite | Résultat |
|---|---:|
| `test_us13_benchmark.py` | 7/7 |
| `test_us13_execution_plans.py` | 7/7 |
| `test_us13_join_strategies.py` | 6/6 |
| `test_us13_api_comparison.py` | 4/4 |
| **Total US-13** | **24/24** |

Captures des tests : [protocole](../../screenshots/epic-03/us-13/01-tests-protocole-benchmark.png) ·
[jointures](../../screenshots/epic-03/us-13/03-tests-strategies-jointure.png) ·
[plans](../../screenshots/epic-03/us-13/08-tests-plans-execution.png) ·
[comparaison des API](../../screenshots/epic-03/us-13/13-tests-comparaison-api.png)

Démonstration du protocole sur l'agrégation RDD par ville : 5 mesures entre 0,589 et 0,773 s, médiane de 0,625 s, puis 0,638 s lors d'une seconde exécution.

![Démonstration du protocole](../../screenshots/epic-03/us-13/02-demonstration-protocole.png)

### Plans d'exécution et Catalyst (ST-13-02)

```mermaid
flowchart LR
    A["Parsed<br/>'city non résolu"] --> B["Analyzed<br/>city#5: string"]
    B -->|"règles Catalyst"| C["Optimized<br/>plan réécrit"]
    C -->|"choix physiques"| D["Physical<br/>FileScan, HashAggregate,<br/>BroadcastHashJoin"]
    D -->|"Tungsten"| E["Code Java généré<br/>par étape"]
```

Optimisations détectées automatiquement sur les requêtes d'US-10 :

| Optimisation | Agrégation par ville | Filtrée Marrakech | Top 5 | Jointure par catégorie |
|---|:---:|:---:|:---:|:---:|
| Fusion des filtres (`CombineFilters`) | · | ✔ | ✔ | · |
| `isnotnull` déduit (`InferFiltersFromConstraints`) | · | ✔ | ✔ | ✔ |
| Élagage de colonnes (`ColumnPruning`) | ✔ | ✔ | ✔ | ✔ |
| Filtres poussés à la source JSON | · | ✔ | ✔ | ✔ |
| Filtre déplacé avant la jointure | · | · | · | ✔ |
| `LEFT JOIN` transformé en `INNER JOIN` | · | · | · | ✔ |
| Agrégation partielle puis finale | ✔ | ✔ | ✔ | ✔ |
| `orderBy` + `limit` en `TakeOrderedAndProject` | · | · | ✔ | · |
| Jointure broadcast | · | · | · | ✔ |

![Optimisations Catalyst](../../screenshots/epic-03/us-13/09-optimisations-catalyst.png)

**Plans commentés de la jointure par catégorie** ([texte complet](us-13-plans/04-jointure-revenus-par-categorie.txt)) :

| Plan | Observation |
|---|---|
| Parsed / Analyzed | `Join LeftOuter`, puis `Filter (status = COMPLETED AND isnotnull(merchant_id))` au-dessus de la jointure, tel qu'écrit dans US-10 ; l'Analyzed ajoute les types (`total_mad: decimal(28,2)`). |
| Optimized | `Join Inner` : le filtre `isnotnull(merchant_id)` supprime les lignes que le `LEFT JOIN` aurait ajoutées. Le filtre `status = COMPLETED` passe sous la jointure et fusionne avec `type = P2M`. Seules `payee_id` et `amount_mad` sont conservées côté transactions. |
| Physical | `FileScan json` ne lit que 4 colonnes sur 10, avec `PushedFilters: [EqualTo(type,P2M), EqualTo(status,COMPLETED), …]`. `BroadcastHashJoin … BuildRight` diffuse les 300 commerçants. `partial_count` / `partial_sum`, puis `Exchange`, puis l'agrégation finale. |

![Plan parsé](../../screenshots/epic-03/us-13/10-plan-parse-jointure.png)
![Plan optimisé](../../screenshots/epic-03/us-13/11-plan-optimise-jointure.png)
![Plan physique](../../screenshots/epic-03/us-13/12-plan-physique-jointure.png)

Les données ne sont pas mises en cache pour cette analyse : un `InMemoryTableScan` masquerait l'élagage de colonnes et les filtres poussés à la source.

### Stratégies de jointure (ST-13-03)

AQE est désactivé pendant l'expérience, sinon Spark peut remplacer à l'exécution la `SortMergeJoin` demandée par une `BroadcastHashJoin`.

| Stratégie | Opérateur | Shuffles | Lignes | Médiane |
|---|---|---:|---:|---:|
| `auto` (sans indice) | `BroadcastHashJoin` | 0 | 32 123 | — |
| `broadcast` | `BroadcastHashJoin` | 0 | 32 123 | **0,102 s** |
| `sort_merge` | `SortMergeJoin` | 2 | 32 123 | 1,014 s |

Résultats identiques entre les trois stratégies, doublons compris (`exceptAll` vide dans les deux sens). Les 32 123 lignes correspondent à tous les paiements P2M : chaque `payee_id` trouve son commerçant.

**La jointure broadcast est environ 10 fois plus rapide.** La `SortMergeJoin` redistribue les deux tables en 200 partitions (`Exchange hashpartitioning`) puis les trie ; la `BroadcastHashJoin` copie une fois le référentiel sur chaque executor et laisse les transactions sur place. Avec 300 commerçants (environ 50 Ko) face au seuil `spark.sql.autoBroadcastJoinThreshold` de 10 Mo, le broadcast est la stratégie adaptée, et Spark la choisit seul. La `SortMergeJoin` reste pertinente pour joindre deux grandes tables.

![Stratégies observées](../../screenshots/epic-03/us-13/04-strategies-observees.png)
![Durées des jointures](../../screenshots/epic-03/us-13/05-durees-jointures.png)
![Plan broadcast](../../screenshots/epic-03/us-13/06-plan-broadcast.png)
![Plan sort-merge](../../screenshots/epic-03/us-13/07-plan-sort-merge.png)

### Performances RDD, DataFrame et Spark SQL (ST-13-04)

Résultats normalisés identiques pour les trois API sur les deux requêtes. Le périmètre correspond à US-07 : 10 villes, Rabat avec 5 617 événements et une moyenne de 2 189,76 MAD, M-018 en tête avec 218 217,62 MAD.

| Requête | RDD | DataFrame | Spark SQL |
|---|---:|---:|---:|
| Agrégation par ville | 0,681 s | 0,406 s (0,60×) | 0,240 s (0,35×) |
| Top 5 commerçants | 0,609 s | 0,224 s (0,37×) | 0,174 s (0,29×) |

Médianes sur 5 mesures ; entre parenthèses, rapport au temps RDD.

![Comparaison des API](../../screenshots/epic-03/us-13/14-comparaison-rdd-dataframe-sql.png)

**Analyse des écarts :**

- **RDD, le plus lent.** Les fonctions `lambda` s'exécutent dans des processus Python : chaque ligne est sérialisée entre la JVM et Python, et le cache contient des objets Python à désérialiser à chaque exécution. Spark ne voit pas l'intérieur des fonctions et n'optimise rien.
- **DataFrame et SQL, 2 à 3,5 fois plus rapides.** L'exécution reste dans la JVM, sur un cache en colonnes compressé ; Catalyst élague les colonnes et réalise l'agrégation en deux phases ; Tungsten génère du code compilé pour l'étape entière.
- **Écart plus marqué sur le Top 5.** La requête filtre P2M et COMPLETED : en RDD, le filtre s'exécute en Python sur les 50 000 lignes ; en DataFrame et SQL, seules quatre colonnes sont lues et le filtre s'exécute dans la JVM.
- **DataFrame et SQL sont équivalents.** Les deux passent par le même Catalyst et produisent des plans optimisés équivalents. L'écart mesuré (0,406 s contre 0,240 s) s'explique très probablement par l'ordre des mesures (SQL est mesuré en dernier, sur une JVM déjà compilée à la volée) et par le bruit (maximum DataFrame de 0,660 s). Il ne permet pas de conclure qu'une API est plus rapide que l'autre.

### Synthèse comparative (ST-13-05)

| API | Typage et vérification | Optimisation | Disponible en PySpark | Usage dans SahlPay |
|---|---|---|---|---|
| RDD | Objets Python sans schéma ; erreurs détectées à l'exécution, dans les tâches | Aucune : code opaque pour Spark | Oui | Démonstration du fonctionnement interne (US-07, US-08) |
| DataFrame | Schéma explicite ; colonnes et types vérifiés à l'analyse, avant l'exécution | Catalyst + Tungsten | Oui | Analyses batch et Silver (US-09 à US-12) |
| Dataset | Typage fort à la compilation (classes Scala/Java, encoders) | Catalyst + Tungsten, mais les lambdas typées restent opaques | **Non** : Scala et Java uniquement | Non utilisé ; GraphX en Scala relève de l'API RDD |
| Spark SQL | Requête texte ; tables, colonnes et types vérifiés à l'analyse | Catalyst + Tungsten, même plan qu'en DataFrame | Oui | Analyses équivalentes (US-10) |

**Catalyst** est l'optimiseur des API structurées : il transforme le plan logique par règles (fusion et déplacement des filtres, élagage, élimination de jointures externes), puis choisit le plan physique (stratégie de jointure, agrégation partielle). **Tungsten** exécute ce plan : format binaire en mémoire hors objets Java, cache en colonnes et génération de code par étape (*whole-stage codegen*). Les RDD et les UDF Python échappent aux deux.

**UDF Python et fonctions natives (US-11).** La classification `amount_band` en fonctions natives est 14,61 fois plus rapide que l'UDF Python (médiane 0,1295 s contre 1,8915 s, 0 divergence sur 50 000 événements). Le plan UDF contient `BatchEvalPython` : les lignes partent vers un processus Python, comme avec les RDD. Le plan natif contient un `CASE WHEN` visible et optimisable par Catalyst. Le mécanisme est le même que l'écart RDD / DataFrame mesuré ici : **tout passage par du code Python opaque coûte une sérialisation et prive Spark de ses optimisations.**

**Conclusions fondées sur les mesures :**

1. Pour les traitements SahlPay, privilégier DataFrame ou Spark SQL : 2 à 3,5 fois plus rapides que les RDD à résultat identique.
2. Choisir entre DataFrame et SQL selon la lisibilité : les performances sont équivalentes.
3. Remplacer les UDF Python par des fonctions natives dès que possible (14,6 fois plus rapide dans US-11).
4. Laisser Spark diffuser les référentiels de petite taille : la jointure broadcast est 10 fois plus rapide que la sort-merge sur le référentiel des commerçants.

**Limites :** mesures sur un cluster local de deux workers, avec un jeu de 50 000 événements ; les temps absolus ne représentent pas un cluster de production. Les temps excluent le chargement initial et les comparaisons DataFrame / SQL sont sensibles à l'ordre d'exécution. Le benchmark UDF d'US-11 a été réalisé en `local[2]` sur Spark 3.5.9. Le Dataset n'est pas mesurable en PySpark.

## Réutilisation

- `us13_benchmark.run_benchmark()` et `cache_and_count()` s'appliquent à toute comparaison de performances des US suivantes : fournir une fonction qui se termine par une action.
- `us13_execution_plans.plan_sections()` et `catalyst_observations()` analysent n'importe quel DataFrame, par exemple les transformations Silver d'US-12 ou les requêtes streaming.
- Pour les enrichissements par référentiel (commerçants, appareils), conserver la jointure broadcast automatique ; vérifier le plan avec `explain()` si la taille du référentiel augmente au-delà de 10 Mo.
- Les nouveaux traitements doivent utiliser DataFrame ou Spark SQL et des fonctions natives, et réserver les RDD aux cas où l'API structurée ne suffit pas.
