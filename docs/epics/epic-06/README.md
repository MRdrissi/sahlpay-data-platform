# EPIC-06 — Analyse de graphes et détection de fraude

**SahlPay · SBD-6 · US-23 à US-28**

Sur les **49 000 événements Silver** de l’historique de référence, Spark retrouve les trois scénarios
injectés et repère un cycle supplémentaire. Les **quatre signalements** sont disponibles dans
`s3a://lake/gold/graph_analysis/`. Chacun contient les relations qui permettent à un analyste de vérifier le résultat.

Pour explorer les résultats, ouvrir le [notebook des sous-graphes](../../../notebooks/us28_sous_graphes.ipynb).
Pour connecter le dashboard de l’EPIC-07, consulter le [contrat Parquet et les exemples PyArrow](us-28-graph-export.md).

## Du graphe Silver aux signalements Gold

```mermaid
flowchart TD
    A["Historique Silver · 49 000 événements"] --> B["US-23 · Sommets et arêtes"]
    B --> C["US-24 · Motifs GraphFrames"]
    B --> D["US-25 · Métriques GraphX"]
    B --> E["US-26 · Sous-graphe commun"]
    E --> F["Comparaison des deux moteurs"]
    C --> G["US-27 · Seuils et évaluation"]
    G --> H["US-28 · Signalements et arêtes"]
    B -->|"Arêtes orientées"| H
    H --> I["Notebook Mermaid"]
    H --> J["Données du dashboard"]
```

Les **20 317 sommets** représentent 10 047 portefeuilles, 9 970 appareils et 300 commerçants.
Les **37 950 arêtes** regroupent les événements par origine, destination et relation.
Un paiement terminé contribue à la fois à l’usage d’un appareil et à un flux financier.
Pour calculer les montants, seules les relations `PAYS_MERCHANT` et `TRANSFERS_TO` comptent.
Elles retiennent les événements `COMPLETED`. La relation `USES_DEVICE` inclut tous les statuts.

| Guide | Question traitée | Résultat vérifié |
| --- | --- | --- |
| [US-23 · Modèle](us-23-graph-model.md) | Comment partager le graphe entre les deux moteurs ? | Chaque sommet a un identifiant métier `id` et un identifiant numérique stable `vid`. |
| [US-24 · GraphFrames](us-24-graphframes.md) | Quels portefeuilles partagent un appareil, versent à un collecteur ou forment un cycle ? | 120 paires sur l’appareil partagé, 40 payeurs pour le collecteur et 2 triangles orientés. |
| [US-25 · GraphX](us-25-graphx.md) | Comment les sommets sont-ils reliés et classés ? | 243 composantes connexes. La plus grande regroupe 19 756 sommets. PageRank place `M-148` en tête. |
| [US-26 · Comparaison](us-26-graph-comparison.md) | Les deux moteurs donnent-ils les mêmes résultats ? | Sur 3 946 sommets et 7 983 arêtes, les degrés et les composantes concordent. L’écart maximal de PageRank vaut 8,9 × 10⁻¹⁵. |
| [US-27 · Évaluation](us-27-anomaly-thresholds.md) | Quels seuils retrouvent les scénarios injectés ? | Les trois scénarios sont retrouvés avec tous leurs membres. Un autre cycle atteint le seuil minimal. |
| [US-28 · Export](us-28-graph-export.md) | Comment examiner chaque signalement ? | 4 lignes, 7 colonnes et 3 partitions Parquet. La réexécution conserve les valeurs, y compris `detected_at`. |

## Interpréter les résultats

| Signalement | Observation sur le graphe complet | Preuve |
| --- | --- | --- |
| Appareil partagé `D-FRAUD-SHARED-000` | 16 portefeuilles et 160 utilisations | [Vue de l’appareil](../../screenshots/epic-06/us-28/07-shared-device.png) |
| Collecteur `W-88999` | 400 virements de 40 payeurs, soit 7 017,72 MAD au total | [Vue du collecteur](../../screenshots/epic-06/us-28/08-collector.png) |
| Cycle injecté `W-88101` | 80 virements par arête, soit 28 800,00 MAD sur le triangle | [Les deux cycles](../../screenshots/epic-06/us-28/09-transfer-cycles.png) |
| Cycle supplémentaire `W-13087` | Un virement par arête, soit 5 776,79 MAD sur le triangle | [Direction des virements](us-28-graph-export.md) |

Le dernier cycle existe dans les données, mais le producteur ne l’a pas injecté. L’US-27 le compte donc comme
un faux positif estimé. Exiger deux virements par arête l’écarte tout en conservant le cycle injecté sur cet historique.
Ce résultat dépend du jeu de référence. Les flux agrégés ne permettent pas d’établir la chronologie ni de conclure à une fraude.

### Performances sur le sous-graphe commun

Après un échauffement, l’US-26 mesure cinq exécutions par algorithme sur les mêmes données et avec les mêmes ressources.
Les médianes ci-dessous concernent le sous-graphe de comparaison.

| Algorithme | GraphFrames | GraphX |
| --- | ---: | ---: |
| Degrés | 1,349 s | 0,665 s |
| Composantes connexes | 9,707 s | 3,205 s |
| PageRank | 2,694 s | 2,449 s |

L’écart le plus marqué concerne les composantes connexes. Dans ce test, GraphFrames réalise des jointures
et écrit des checkpoints dans MinIO. GraphX propage les identifiants avec Pregel. Pour PageRank,
GraphFrames appelle lui-même GraphX, ce qui aide à expliquer les durées proches.

## Reproduire les contrôles

Depuis la racine du projet, utiliser Docker Compose avec le bucket MinIO `lake`, les identifiants du projet
et l’historique Silver de l’US-12 dans `s3a://lake/silver/transactions_history/`.
Les lanceurs démarrent un pilote temporaire et utilisent Spark 3.5.7 avec deux workers.

```powershell
docker compose up -d minio spark-master spark-worker-1 spark-worker-2
docker compose ps -a
.\graph\run_us23.ps1 -Action check
```

Le premier contrôle reconstruit le graphe en mémoire. Si les deux tables Silver sont absentes,
suivre la [première publication de l’US-23](us-23-graph-model.md). Si une seule table existe, vérifier
les journaux de publication avant de poursuivre. Quand les deux tables sont disponibles, les commandes suivantes
contrôlent les entrées et les calculs sans remplacer les tables Silver ou Gold.

```powershell
.\graph\run_us24.ps1
.\graph\run_us25.ps1 -Source parquet -Task load
.\graph\run_us26.ps1 -Action check
.\graph\run_us27.ps1 -Action check
.\graph\run_us28.ps1 -Action check
```

Le mode `check` de l’US-28 prépare les signalements sans écrire. Si les résultats de l’US-27 sont absents,
il recalcule les règles sur le graphe Silver. Pour publier, relire et vérifier l’idempotence, suivre
la [procédure de l’US-28](us-28-graph-export.md). La commande `replay` réécrit la table après comparaison.

Pour une démonstration sans cluster, consulter les [diagrammes du jeu réduit](us-28-subgraphs.md).
Ce jeu comporte trois signalements. Le quatrième apparaît uniquement sur l’historique complet de référence.

## Tables MinIO à réutiliser

Les chemins ci-dessous sont relatifs à `s3a://lake/`.

| Préfixe | Contenu |
| --- | --- |
| `silver/graph/vertices/` et `silver/graph/edges/` | Graphe commun aux deux moteurs |
| `gold/graph_metrics/graphx/` | Degrés, composantes connexes et PageRank par sommet |
| `gold/graph_comparison/` | Sous-graphe commun, résultats et temps de calcul |
| `gold/graph_anomalies/` | Signalements des règles, évaluation et sensibilité aux seuils |
| `gold/graph_analysis/` | Signalements enrichis pour le dashboard, partitionnés par `anomaly_type` |

Le dashboard doit lire la racine de `gold/graph_analysis/` avec la découverte des partitions Hive.
Le [schéma de référence](../../../graph/graphframes/graph_analysis_contract.py) distingue les portefeuilles
triés dans `members` des relations orientées dans `edges`. Pour tracer une flèche, utiliser `src` et `dst`.
Le montant `total_mad` est déjà cumulé sur l’arête.
