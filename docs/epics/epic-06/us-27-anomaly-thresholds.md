# US-27 — Seuils d’anomalie, scénarios injectés et faux positifs

**EPIC-06 · Graph Analytics · SBD-34**

Les détecteurs de l’[US-24](us-24-graphframes.md) mesurent le graphe de l’[US-23](us-23-graph-model.md) :
appareils partagés, comptes collecteurs, cycles de transferts.
Cette US les transforme en signalements par des règles à seuils paramétrables.
Elle vérifie ensuite que ces règles retrouvent les scénarios injectés par le producteur
et compte les signalements qui ne figurent pas dans cette vérité terrain.

Un signalement oriente une vérification. Il ne conclut jamais à une fraude.

## 1. Objectif

```mermaid
flowchart LR
    G["Graphe US-23<br/>20 317 sommets · 37 950 arêtes"] --> D["Détecteurs US-24<br/>appareils partagés · collecteurs · cycles"]
    D -->|"calculés une fois, en cache"| R["Règles à seuils<br/>us27_rules.py"]
    R --> S["Signalements<br/>anomaly_type · entity_id · members · score · evidence"]
    T["Vérité terrain<br/>producer/domain/fraud.py"] --> E
    S --> E["Évaluation<br/>rappel · faux positifs · sensibilité"]
    S --> O["s3a://lake/gold/graph_anomalies/<br/>vers l’US-28"]
    E --> O
```

## 2. Livrables

| Sous-tâche | Fichiers | Rôle |
|---|---|---|
| ST-27-01 · SBD-167 | [us27_rules.py](../../../graph/graphframes/us27_rules.py) | Seuils, justification de chaque valeur par défaut, grille de sensibilité, vérité terrain |
| ST-27-02 · SBD-168 | [us27_detection.py](../../../graph/graphframes/us27_detection.py) | `detect_anomalies(graph, rules)` : un tableau unique de signalements |
| ST-27-03 · SBD-169 | [us27_evaluation.py](../../../graph/graphframes/us27_evaluation.py), [run_us27_detection.py](../../../graph/graphframes/run_us27_detection.py), [run_us27.ps1](../../../graph/run_us27.ps1) | Rappel, faux positifs estimés, sensibilité, export |
| Tests | [test_us27_rules.py](../../../graph/tests/test_us27_rules.py), [test_us27_detection.py](../../../graph/tests/test_us27_detection.py), [test_us27_evaluation.py](../../../graph/tests/test_us27_evaluation.py) | 21 tests, dont 9 avec GraphFrames sur le jeu réduit |

### Règles et seuils retenus

| Règle | Condition de signalement | Seuil par défaut |
|---|---|---|
| Appareil partagé (`shared_device`) | Nombre de portefeuilles distincts reliés à l’appareil ≥ `min_wallets_per_device` | 3 |
| Compte collecteur (`collector`) | Payeurs distincts ≥ `min_distinct_payers` **et** montant moyen reçu ≤ `max_avg_amount_mad` | 3 payeurs, 50 MAD |
| Cycle de transferts (`transfer_cycle`) | Triangle orienté de 3 portefeuilles (`cycle_length`) dont chaque arête porte au moins `min_cycle_transfers` transferts | 3, 1 transfert |

Les valeurs par défaut s’appuient sur le graphe de référence (graine 42) et sur le jeu réduit de l’US-23,
qui doit être entièrement détecté.

| Seuil | Graphe ordinaire | Scénario injecté | Raison du choix |
|---|---|---|---|
| `min_wallets_per_device` = 3 | 1 portefeuille par appareil (9 969 appareils) | 16 (3 dans le jeu réduit) | Ignore un appareil partagé par deux personnes et garde le jeu réduit |
| `min_distinct_payers` = 3 | 6 payeurs au plus | 40 (3 dans le jeu réduit) | Seul, ce seuil signalerait 774 portefeuilles. Il est combiné au montant |
| `max_avg_amount_mad` = 50 | 1 % des bénéficiaires sous 99 MAD, médiane d’environ 2 493 MAD | 17,54 MAD (15 dans le jeu réduit) | Avec au moins 3 payeurs, seul `W-88999` reste |
| `min_cycle_transfers` = 1 | Triangle naturel à 1 transfert par arête | 80 par arête (1 ou 2 dans le jeu réduit) | Garde le cycle du jeu réduit. Le triangle naturel devient le faux positif attendu |

### Vérité terrain

`producer/domain/fraud.py` injecte trois scénarios dans les 80 premières positions de chaque bloc
de 5 000 événements. `derive_ground_truth()` rejoue cette fonction. Un test vérifie que les constantes
du module correspondent au code du producteur.

| Scénario | Entité | Membres |
|---|---|---|
| Appareil partagé | `D-FRAUD-SHARED-000` | `W-88001` à `W-88016` (16) |
| Cycle de transferts | `W-88101` | `W-88101` → `W-88102` → `W-88103` → `W-88101` |
| Compte collecteur | `W-88999` | `W-88200` à `W-88239` (40), 5 à 30 MAD par transfert |

### Format des signalements

| Colonne | Type | Contenu |
|---|---|---|
| `anomaly_type` | STRING | `shared_device`, `collector` ou `transfer_cycle` |
| `entity_id` | STRING | Appareil, portefeuille collecteur ou premier portefeuille du cycle |
| `members` | ARRAY<STRING> | Portefeuilles concernés, triés |
| `score` | DOUBLE | Mesure divisée par le seuil, au moins 1 |
| `evidence` | STRING | Raison lisible, avec la mesure et le seuil |

Le score classe les signalements d’un même type. Il ne mesure pas une probabilité de fraude.

## 3. Utilisation

Depuis la racine du dépôt, avec Spark et MinIO démarrés et le graphe de l’US-23 publié
(`.\graph\run_us23.ps1 -Action publish`).

```powershell
# Tests (producer/ est monté pour comparer la vérité terrain au code du producteur)
docker compose run --rm -T --no-deps `
    --volume "${PWD}/graph:/home/spark/graph:ro" `
    --volume "${PWD}/producer:/home/spark/producer:ro" `
    --workdir /home/spark `
    jupyter python3 -m unittest -v `
    graph.tests.test_us27_evaluation graph.tests.test_us27_detection graph.tests.test_us27_rules

# Signalements, rappel, faux positifs et sensibilité sur le graphe complet, sans écriture
.\graph\run_us27.ps1 -Action check

# Même calcul, puis export pour l’US-28
.\graph\run_us27.ps1 -Action publish
```

`publish` refuse de remplacer un export existant, sauf avec `-Overwrite`.

Pour changer un seuil, modifier la valeur par défaut dans `AnomalyRules` et sa justification
dans `JUSTIFICATIONS`. En Python, `DEFAULT_RULES.with_overrides(min_cycle_transfers=2)`
renvoie un nouveau jeu de règles validé.

| Chemin dans `s3a://lake/gold/graph_anomalies/` | Contenu |
|---|---|
| `signals/` | Signalements avec les seuils par défaut, lus par l’US-28 |
| `evaluation/` | Rappel et faux positifs par scénario |
| `sensitivity/` | Résultat de chaque valeur de la grille de sensibilité |

## 4. Validation

Exécution du 20/12/2026 sur le cluster Spark 3.5.7, graphe complet de l’US-23.

### Signalements avec les seuils par défaut

| Type | Entité | Membres | Score | Preuve |
|---|---|---:|---:|---|
| collector | `W-88999` | 40 | 13,33 | 40 payeurs distincts, 400 transferts, moyenne de 17,54 MAD |
| shared_device | `D-FRAUD-SHARED-000` | 16 | 5,33 | 16 portefeuilles sur un appareil |
| transfer_cycle | `W-88101` | 3 | 80,00 | Au moins 80 transferts par arête, 28 800 MAD au total |
| transfer_cycle | `W-13087` | 3 | 1,00 | `W-13087` → `W-18138` → `W-16501`, 1 transfert par arête, 5 776,79 MAD |

### Rappel et faux positifs estimés

| Scénario | Entité trouvée | Membres retrouvés | Rappel | Faux positifs estimés |
|---|---|---:|---:|---|
| Appareil partagé | oui | 16 / 16 | 100 % | 0 |
| Cycle de transferts | oui | 3 / 3 | 100 % | 1 (`W-13087`) |
| Compte collecteur | oui | 40 / 40 | 100 % | 0 |

Le rappel atteint 100 % sur les trois scénarios avec les seuils par défaut.

Le triangle `W-13087` n’a pas été injecté. C’est pourtant un vrai cycle de transferts dans les données,
et la règle le signale à raison. Il se distingue du cycle injecté par son intensité : 1 transfert par arête
contre 80, d’où un score de 1,00 contre 80,00. Un analyste l’écarterait après vérification.

### Sensibilité des seuils

Chaque ligne modifie un seul seuil. Les autres gardent leur valeur par défaut (*).

| Seuil | Valeurs | Scénario trouvé | Faux positifs du scénario |
|---|---|---|---|
| `min_wallets_per_device` | 2 · 3* · 5 · 10 | oui | 0 |
| `min_wallets_per_device` | 20 | **non** (16 portefeuilles) | 0 |
| `min_distinct_payers` | 2 · 3* · 5 · 10 · 20 | oui | 0 |
| `max_avg_amount_mad` | 30 · 50* · 100 · 200 | oui | 0 |
| `max_avg_amount_mad` | 500 | oui | **3** |
| `min_cycle_transfers` | 1* | oui | **1** (`W-13087`) |
| `min_cycle_transfers` | 2 · 5 · 10 · 50 | oui | 0 |

Trois enseignements :

- Un seuil trop strict fait perdre un scénario : à 20 portefeuilles, l’appareil partagé n’est plus détecté.
- Un seuil trop large fait apparaître des faux positifs : à 500 MAD de moyenne, trois bénéficiaires ordinaires
  rejoignent `W-88999`.
- `min_cycle_transfers` = 2 supprime le seul faux positif sans perdre le cycle injecté. La valeur 1 reste
  par défaut parce que le jeu réduit de l’US-23 contient une arête à 1 transfert.
  Sur des données réelles, 2 serait le meilleur réglage observé.

Le seuil de payeurs ne change rien seul entre 2 et 20, parce que la condition de montant élimine déjà
tous les bénéficiaires ordinaires. Les deux conditions du collecteur se complètent.

### Captures

| N° | Contenu |
|---|---|
| [01](../../screenshots/epic-06/us-27/01-check-recall-sensitivity.png) | `check` : signalements, rappel, faux positifs et sensibilité |
| [02](../../screenshots/epic-06/us-27/02-publish.png) | `publish` : écriture et relecture des trois exports |
| [03](../../screenshots/epic-06/us-27/03-tests.png) | 21 tests réussis |
| [04](../../screenshots/epic-06/us-27/04-minio-graph-anomalies.png) | Exports dans MinIO |

## 5. Limites et réutilisation

- **Données simulées.** Les scénarios sont injectés par le producteur et le reste du trafic est aléatoire.
  Les seuils sont calés sur ce jeu. Sur de vraies données, ils devraient être recalibrés avec la même méthode.
- **Faux positifs estimés.** Seuls les scénarios injectés sont connus. Un signalement hors vérité terrain
  peut être une vraie structure suspecte que personne n’a injectée, comme le triangle `W-13087`.
- **Pas de conclusion automatique.** Un collecteur peut être une cagnotte légitime, un appareil partagé
  un téléphone familial. Les signalements servent à prioriser une vérification humaine.
- **Graphe agrégé.** Les arêtes de l’US-23 cumulent toute la période. Les règles ne tiennent compte
  ni de l’ordre ni de la vitesse des transferts. Un cycle étalé sur des semaines est traité comme un cycle rapide.
- **Cycles de longueur 3 uniquement**, comme le motif de l’US-24.
- **Réutilisation.** L’US-28 lit `signals/` pour exporter et visualiser un sous-graphe suspect.
  `apply_rules` et `evaluate` acceptent tout autre jeu de seuils ou toute autre vérité terrain au même format.
