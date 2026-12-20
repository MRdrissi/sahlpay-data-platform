# US-24 — Degrés, appareils partagés et cycles de transferts

**EPIC-06 · Graph Analytics · SBD-31**

Les analyses utilisent le [graphe orienté de l’US-23](us-23-graph-model.md).
Les 20 317 sommets représentent des portefeuilles, des appareils et des commerçants.
Les 37 950 arêtes regroupent les événements par triplet `(src, dst, relation)`.
Un même couple de portefeuilles peut donc échanger plusieurs virements sur une seule arête.

## 1. Résultats de référence

Le [jeu réduit](../../../graph/fixtures/us23/README.md) sert à vérifier les règles
sur des cas connus. Les valeurs du lot complet ont été vérifiées sur une
reconstruction locale des tables Parquet de l’US-23. La section 3 consigne
séparément l’exécution distribuée sur les tables de MinIO.

| Indicateur | Jeu réduit | Lot complet de référence |
|---|---:|---:|
| Sommets | 26 | 20 317 |
| Arêtes | 21 | 37 950 |
| Payeurs distincts de W-88999 | 3 | 40 |
| Virements reçus par W-88999 | 3 | 400 |
| Montant reçu par W-88999 (MAD) | 45,00 | 7 017,72 |
| Montant moyen par virement (MAD) | 15,00 | 17,54 |
| Portefeuilles sur D-FRAUD-SHARED-000 | 3 | 16 |
| Paires non ordonnées sur cet appareil | 3 | 120 |
| Cycles orientés à trois portefeuilles | 1 | 2 |

### ST-24-01 · Degrés et collecteurs

Le [module des degrés](../../../graph/graphframes/us24_degrees.py) utilise
`inDegrees`, `outDegrees` et `degrees` sur le graphe entier puis sur chaque
relation. Une jointure gauche avec les sommets conserve les degrés nuls.
Les égalités de classement se départagent par identifiant croissant.

| Relation | Somme des degrés entrants | Somme des degrés sortants | Somme des degrés totaux |
|---|---:|---:|---:|
| USES_DEVICE | 9 985 | 9 985 | 19 970 |
| TRANSFERS_TO | 9 833 | 9 833 | 19 666 |
| PAYS_MERCHANT | 18 132 | 18 132 | 36 264 |
| **Ensemble** | **37 950** | **37 950** | **75 900** |

Chaque arête contribue une fois à chaque extrémité. Sur `TRANSFERS_TO`,
le degré entrant compte les payeurs distincts. Le premier bénéficiaire,
`W-88999`, reçoit 400 virements de 40 payeurs. La moyenne par virement se
calcule par `sum(total_mad) / sum(tx_count)`, soit 7 017,72 / 400 = 17,54 MAD
après arrondi.

![Degrés par relation et classement des bénéficiaires](../../screenshots/epic-06/us-24/01-degrees-collectors.png)

### ST-24-02 · Appareils partagés

Le [module des appareils](../../../graph/graphframes/us24_shared_devices.py)
recherche le motif `(a)-[e1]->(d); (b)-[e2]->(d)` sur les liens distincts
`USES_DEVICE`. Les sommets `a` et `b` sont des portefeuilles et `d` un appareil.
La condition `a.id < b.id` élimine les auto-associations et les paires inversées.

L’appareil `D-FRAUD-SHARED-000` relie les 16 portefeuilles de `W-88001`
à `W-88016`. Cela donne 16 × 15 / 2 = 120 paires. Le nombre de portefeuilles
provient de l’union des identifiants aux deux extrémités des paires.

### ST-24-03 · Cycles de transferts

Le [module des cycles](../../../graph/graphframes/us24_cycles.py) recherche
`(a)-[]->(b); (b)-[]->(c); (c)-[]->(a)` sur les liens `TRANSFERS_TO`.
Il écarte les boucles sur soi-même et place le plus petit identifiant en
première position. Les trois rotations d’un cycle donnent une seule ligne.
Le sens inverse, s’il existe, représente un autre cycle.

Le lot complet de référence contient deux triangles orientés.

- `W-88101 → W-88102 → W-88103 → W-88101` correspond au scénario injecté.
- `W-13087 → W-18138 → W-16501 → W-13087` apparaît aussi dans les données simulées.

La validation demande une occurrence du premier cycle. Elle accepte d’autres
triangles. Les arêtes agrégées décrivent des liens sur la période entière.
Elles ne prouvent ni la circulation des mêmes fonds dans l’ordre du cycle,
ni une fraude.

![Appareil partagé, portefeuilles associés et cycles orientés](../../screenshots/epic-06/us-24/02-devices-cycles.png)

## 2. Reproduire les analyses

Depuis la racine du dépôt, utiliser Docker Compose et l’image Jupyter
du projet avec Spark 3.5.7, Java 17 et GraphFrames 0.9.2. Au premier usage,
construire l’image avec `docker compose build jupyter` si elle est absente.

### Vérifier les 24 tests de l’US-24 sur le jeu réduit

```powershell
docker compose run --rm -T --no-deps `
    --volume "${PWD}/graph:/home/spark/graph:ro" `
    --workdir /home/spark `
    jupyter python3 -m unittest -v `
    graph.tests.test_us24_degrees `
    graph.tests.test_us24_shared_devices `
    graph.tests.test_us24_cycles
```

Les tests couvrent les [degrés](../../../graph/tests/test_us24_degrees.py),
les [appareils partagés](../../../graph/tests/test_us24_shared_devices.py)
et les [cycles](../../../graph/tests/test_us24_cycles.py). Ils utilisent Spark
en mode local et les données JSONL du dépôt.

### ST-24-04 · Exécuter sur le cluster

Les variables `MINIO_ROOT_USER` et `MINIO_ROOT_PASSWORD` sont fournies par
Docker Compose. Les tables de l’US-23 doivent être disponibles en lecture
sous `s3a://lake/silver/graph/vertices/` et `s3a://lake/silver/graph/edges/`.

```powershell
docker compose up -d minio spark-master spark-worker-1 spark-worker-2
docker compose ps -a
```

Vérifier que les deux workers sont actifs dans l’interface Spark Master
sur le port 8080, puis lancer le traitement.

```powershell
.\graph\run_us24.ps1 -UpdateReport
```

Le [lanceur PowerShell](../../../graph/run_us24.ps1) soumet le
[programme PySpark](../../../graph/graphframes/run_us24_graphframes.py)
à `spark://spark-master:7077` en mode client. Le conteneur temporaire monte
le répertoire `graph/` en lecture seule. Le programme ne réécrit aucune table.

L’option `-UpdateReport` remplace uniquement le bloc de mesures ci-dessous
après validation et sortie réussie de Docker. Sans cette option, les résultats
s’affichent dans le terminal et le fichier reste inchangé.

## 3. Mesures sur le cluster

<!-- US24:BEGIN -->
```text
[3/3] US-24 SUMMARY
Application: app-20261219155239-0000
Master: spark://spark-master:7077 | Spark 3.5.7 | GraphFrames 0.9.2
Vertices=20317  Edges=37950
W-88999 | payers=40 | transfers=400 | total=7017.72 | mean=17.54 MAD
D-FRAUD-SHARED-000 | wallets=16 | pairs=120
Cycles=2 | injected=1
Load and cache              73.348 s
Degrees and rankings        16.565 s
Collectors                   2.047 s
Shared devices               3.033 s
Transfer cycles              3.773 s
Elapsed                     98.792 s
US-24 VALIDATION OK
```
<!-- US24:END -->

Le pilote utilise `perf_counter()`. La première mesure couvre la lecture,
la mise en cache des deux tables et les contrôles initiaux. Les mesures
suivantes incluent les actions Spark qui matérialisent les calculs.
La durée globale inclut également les contrôles intermédiaires et les
affichages. Elle exclut le démarrage de la session et son arrêt.

Ces durées correspondent à une exécution. La charge du cluster et la mise
en cache influencent les résultats. Une comparaison avec GraphX demande
un protocole de mesure commun.

![Identifiant Spark, contrôles et durées de l’exécution distribuée](../../screenshots/epic-06/us-24/03-validation-timings.png)
