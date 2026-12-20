# US-28 · Lire les sous-graphes suspects

Les trois exemples proviennent du [jeu réduit](../../../graph/fixtures/us28/graph_analysis.json).
Le [notebook](../../../notebooks/us28_sous_graphes.ipynb) lit par défaut les quatre signalements Gold.
Un signalement indique une piste à examiner. Il ne suffit pas à établir une fraude.

## 1. Appareil partagé

Trois portefeuilles utilisent le même appareil. La flèche va du portefeuille vers l’appareil.
Le libellé compte les utilisations. Ce lien technique ne porte aucun montant.

```mermaid
flowchart LR
    n0(["Appareil · D-FRAUD-SHARED-000"]):::focus
    n1["W-88001"]:::wallet
    n2["W-88002"]:::wallet
    n3["W-88003"]:::wallet
    n1 -->|"1 usage"| n0
    n2 -->|"1 usage"| n0
    n3 -->|"1 usage"| n0
    classDef focus fill:#134E4A,stroke:#0F766E,color:#FFFFFF,stroke-width:2px
    classDef wallet fill:#EFF6FF,stroke:#2563EB,color:#172554,stroke-width:1.5px
```

## 2. Portefeuille collecteur

Trois payeurs ont versé au total **45,00 MAD** à W-88999. Chaque flèche regroupe les virements d’un payeur.
Le montant indiqué est le cumul de l’arête. La moyenne sur les trois virements est de 15,00 MAD.

```mermaid
flowchart LR
    n0(["Collecteur · W-88999"]):::focus
    n1["W-88202"]:::wallet
    n2["W-88201"]:::wallet
    n3["W-88200"]:::wallet
    n1 -->|"1 tx · 20,00 MAD"| n0
    n2 -->|"1 tx · 15,00 MAD"| n0
    n3 -->|"1 tx · 10,00 MAD"| n0
    classDef focus fill:#134E4A,stroke:#0F766E,color:#FFFFFF,stroke-width:2px
    classDef wallet fill:#EFF6FF,stroke:#2563EB,color:#172554,stroke-width:1.5px
```

## 3. Cycle de transferts

Quatre virements se répartissent sur trois arêtes. Les deux virements de W-88101 vers W-88102
représentent ensemble 240,00 MAD. Le total des flux est de **480,00 MAD**.
Le cycle décrit une structure orientée. Les arêtes agrégées ne prouvent ni l’ordre chronologique
des virements ni la circulation des mêmes fonds.

```mermaid
flowchart LR
    n0(["W-88101"]):::focus
    n1["W-88102"]:::wallet
    n2["W-88103"]:::wallet
    n0 -->|"2 tx · 240,00 MAD"| n1
    n1 -->|"1 tx · 120,00 MAD"| n2
    n2 -->|"1 tx · 120,00 MAD"| n0
    classDef focus fill:#134E4A,stroke:#0F766E,color:#FFFFFF,stroke-width:2px
    classDef wallet fill:#EFF6FF,stroke:#2563EB,color:#172554,stroke-width:1.5px
```

## Reproduire le rendu

Depuis la racine du dépôt, exécuter les tests avec Python 3.10 ou supérieur.

```powershell
python -m unittest discover -s graph/tests -p "test_us28_mermaid.py" -v
```

Les tests comparent le texte produit aux trois blocs Mermaid de cette page.
Le [générateur](../../../graph/graphframes/us28_mermaid.py) utilise la bibliothèque standard.
Il accepte un dictionnaire JSON ou une ligne Spark convertie par `row.asDict(recursive=True)`.

```python
from graph.graphframes.us28_mermaid import render_mermaid

print(render_mermaid(signal, max_nodes=6))
```

Le plafond inclut l’entité centrale. Les liens d’un appareil ou d’un collecteur sont classés
par nombre de transactions décroissant, puis par montant décroissant et identifiant croissant.
Le centre indique la fraction affichée si la vue est partielle. Un triangle exige trois nœuds.
Son parcours suit `src` et `dst`, indépendamment de l’ordre de `members`.

### Ouvrir le notebook dans JupyterLab

Le service Jupyter monte déjà `notebooks/`. Copier les modules de graphe dans un répertoire
temporaire du driver après chaque modification du code ou recréation du conteneur.

```powershell
docker compose up -d minio jupyter
docker compose exec -T jupyter mkdir -p /tmp/sahlpay-us28/graph
docker compose cp ./graph/. jupyter:/tmp/sahlpay-us28/graph/
```

Dans JupyterLab, ouvrir `us28_sous_graphes.ipynb` puis choisir **Run → Run All Cells**.
Le mode `gold` lance Spark en local sur le driver et lit `s3a://lake/gold/graph_analysis/`.
Le mode `fixture` utilise le JSON du dépôt sans Spark ni MinIO. Les deux modes fonctionnent
en lecture seule. Redémarrer le noyau avant de changer de source ou de recharger les modules.
