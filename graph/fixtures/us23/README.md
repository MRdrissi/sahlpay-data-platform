# ST-23-01 — Jeu de référence du graphe SahlPay

Cette fixture fournit les données d’entrée et les résultats attendus pour
les US-23 à US-28. Elle peut être utilisée hors ligne, sans Kafka ni MinIO.
Les trois motifs suspects sont des exemples réduits. Les seuils de détection
du graphe complet seront définis dans l’US-27.

## Fichiers et contrat

| Fichier | Rôle | Effectif |
|---|---|---:|
| [transactions.jsonl](transactions.jsonl) | Silver batch US-12, 11 colonnes | 13 événements, 12 identifiants |
| [vertices.jsonl](vertices.jsonl) | Sommets de référence | 12 portefeuilles, 9 appareils, 5 commerçants |
| [edges.jsonl](edges.jsonl) | Arêtes dirigées agrégées | 21 |
| [expected_metrics.json](expected_metrics.json) | Degrés globaux et par relation, motifs et composantes | 26 sommets couverts |

Chaque ligne JSONL est un objet UTF-8 complet. Les dates sont en UTC.
Les identifiants numériques doivent être lus en entier 64 bits pour conserver
tous leurs chiffres. Les montants sont en MAD, avec deux décimales à la lecture.

Le [contrat PySpark](../../graphframes/graph_contract.py) définit les schémas
et chemins suivants. Aucun test de cette sous-tâche n’écrit dans MinIO.

| Donnée | Schéma | Chemin MinIO |
|---|---|---|
| Entrée Silver batch | `SILVER_SCHEMA` | `s3a://lake/silver/transactions_history/` |
| Sommets | `VERTEX_SCHEMA` | `s3a://lake/silver/graph/vertices/` |
| Arêtes | `EDGE_SCHEMA` | `s3a://lake/silver/graph/edges/` |

## Règles de construction

Chaque identifiant distinct de `payer_wallet`, `payee_id` et `device_id`
devient un sommet, quel que soit le statut. Les préfixes `W-`, `M-` et
`D-` désignent respectivement `wallet`, `merchant` et `device`.

GraphFrames utilise `id`, `src` et `dst`. Pour GraphX, `vid` est la valeur
entière en base 16 des 15 premiers chiffres hexadécimaux du SHA-256 de
l’identifiant métier UTF-8 exact, sans changement de casse. Exemple pour
`W-88001` → `498704146173801958`. Les 60 bits tiennent dans un Long signé.
Une collision reste possible. La construction du graphe doit en refuser
toute occurrence avant publication. Les clés `src_vid` et `dst_vid`
reprennent les mêmes valeurs.

| Relation | Source → destination | Événements pris en compte | Arêtes | Somme de tx_count | Total MAD |
|---|---|---|---:|---:|---:|
| USES_DEVICE | payeur → appareil | Tous les statuts | 11 | 13 | 0 |
| TRANSFERS_TO | payeur → portefeuille bénéficiaire | P2P COMPLETED | 6 | 7 | 525 |
| PAYS_MERCHANT | payeur → commerçant | P2M COMPLETED | 4 | 4 | 420 |

Une arête regroupe les événements d’un même triplet `(src, dst, relation)`.
`first_seen` et `last_seen` sont le minimum et le maximum de `event_time`.
`tx_count` compte les événements retenus. `total_mad` additionne les montants
des flux financiers. L’usage d’un appareil vaut toujours 0 MAD.

Le paiement TX-0000000011 figure avec les statuts AUTHORIZED puis COMPLETED.
Il compte deux utilisations du même appareil et un seul paiement de 80 MAD.
Le paiement rejeté laisse le marchand M-005 isolé. Les deux transferts de
W-88101 vers W-88102 forment une arête de 240 MAD et un degré sortant de 1
pour cette relation.

## Résultats à retrouver

- **Appareil partagé** — D-FRAUD-SHARED-000 relie W-88001, W-88002 et
  W-88003. Trois portefeuilles donnent trois paires non ordonnées.
- **Cycle** — W-88101 → W-88102 → W-88103 → W-88101.
  Les rotations de ce cycle dirigé représentent une seule occurrence.
- **Collecteur** — W-88999 reçoit 10, 15 et 20 MAD depuis W-88200,
  W-88201 et W-88202. Degré entrant TRANSFERS_TO de 3, total de 45 MAD,
  moyenne de 15 MAD par transfert.
- **Bruit** — W-50001 et W-50002 illustrent les statuts multiples et le rejet.
- **Composantes faiblement connexes** — en ignorant l’orientation et
  en incluant les isolés, les six composantes ont pour tailles 7, 7, 6,
  3, 2 et 1. Leur composition exacte figure dans `connected_components`.

Les degrés comptent une fois chaque arête agrégée. La somme des degrés
entrants et celle des sortants valent chacune 21. Le degré total cumulé
vaut 42. Pour comparer GraphFrames et GraphX, compléter par zéro les
degrés absents après jointure avec tous les sommets.

| Sommet | Entrant | Sortant | Total |
|---|---:|---:|---:|
| D-FRAUD-SHARED-000 | 3 | 0 | 3 |
| W-88999 | 3 | 0 | 3 |
| W-88101 | 1 | 2 | 3 |
| W-50001 | 0 | 2 | 2 |
| M-005 | 0 | 0 | 0 |

## Reproduction

Depuis la racine du dépôt, utiliser PySpark 3.5.7, Java 17 et pytest.
Le générateur est facultatif. Les fichiers de référence sont déjà fournis.
Les tests vérifient leur reproductibilité dans un répertoire temporaire.

```powershell
python -m pytest -q graph/tests/test_graph_contract.py
```

Pour régénérer volontairement les quatre fichiers de données après une
modification du scénario, puis inspecter les changements locaux, exécuter

```powershell
python graph/fixtures/us23/generate_fixture.py
git diff -- graph/fixtures/us23
```

Le [générateur](generate_fixture.py) déclare explicitement les arêtes
attendues. Les [tests](../../tests/test_graph_contract.py) les confrontent aux
événements, vérifient les types Spark, les identifiants, les références,
les degrés, les trois motifs et les composantes.

Pour vérifier la lecture Scala depuis la racine du dépôt avec une
installation de Spark, lancer le [contrôle Scala](../../tests/check_us23_scala.scala)
dans un processus dédié qui se termine après le contrôle.

```powershell
spark-shell --master "local[2]" -i graph/tests/check_us23_scala.scala
```

Résultat attendu pour Scala : `US-23 Scala OK | events=13 vertices=26 edges=21`.
Cette vérification lit les données avec Spark SQL. La construction du
graphe complet et l'exécution des algorithmes GraphX viennent ensuite.
