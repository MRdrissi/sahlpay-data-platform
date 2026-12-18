# Fixtures Silver streaming

Jeu de données déterministe pour tester la couche Silver streaming
(contrat, déduplication, enrichissement et sink) sans Kafka ni MinIO.

## Jeux de données

| Fichier | Lignes | Micro-batch | Rôle |
|---|---:|---:|---|
| `transactions/01-initial.jsonl` | 10 | 1 | Lignes valides et invalides |
| `transactions/02-duplicate-and-late.jsonl` | 3 | 2 | Doublon dans le watermark, événement en retard |
| `transactions/03-after-watermark.jsonl` | 2 | 3 | Doublon au-delà du watermark |

Le référentiel commerçants est celui des fixtures US-09, en lecture
seule : [`merchants.json`](../../../../batch/tests/fixtures/dataframes/merchants.json)
(`M-001` à `M-004`).

Pour la lecture batch, charger le dossier `transactions/` avec
`load_transactions` ; pour la lecture streaming, utiliser la source
fichier avec `maxFilesPerTrigger=1` : un fichier par micro-batch,
dans l'ordre des préfixes numériques.

## Contenu ligne par ligne

Heures en UTC. Watermark de déduplication : 15 minutes
(`DEDUP_WATERMARK`), sur `event_time`.

| Batch | `tx_id` | Type | Statut | `event_time` | Catégorie attendue |
|---:|---|---|---|---|---|
| 1 | TX-0000000101 | P2M `M-001` | COMPLETED | 11-07 23:50:00 | Conservée |
| 1 | TX-0000000102 | P2P | COMPLETED | 11-07 23:51:00 | Conservée |
| 1 | TX-0000000103 | P2M `M-999` | COMPLETED | 11-07 23:52:00 | Conservée, commerçant inconnu |
| 1 | TX-0000000104 | P2M `M-002` | AUTHORIZED | 11-07 23:53:00 | Conservée |
| 1 | TX-0000000104 | P2M `M-002` | COMPLETED | 11-07 23:54:00 | Conservée, autre statut |
| 1 | TX-0000000105 | P2M | COMPLETED | 11-07 23:50:30 | Invalide : montant `null` |
| 1 | TX-0000000106 | P2M | COMPLETED | 11-07 23:50:40 | Invalide : montant 0 |
| 1 | TX-0000000107 | P2M | UNKNOWN | 11-07 23:50:50 | Invalide : statut inconnu |
| 1 | TX-0000000108 | P2M `W-30208` | COMPLETED | 11-07 23:51:10 | Invalide : P2M vers un portefeuille |
| 1 | TX-0000000109 | P2P | COMPLETED | 11-07 23:51:20 | Invalide : ville vide |
| 2 | TX-0000000101 | P2M `M-001` | COMPLETED | 11-07 23:50:00 | Doublon exact dans le watermark |
| 2 | TX-0000000110 | P2M `M-003` | COMPLETED | 11-08 00:30:00 | Conservée, fait avancer le watermark |
| 2 | TX-0000000111 | P2M `M-001` | COMPLETED | 11-08 00:05:00 | Conservée, 25 min de retard sur 00:30 |
| 3 | TX-0000000104 | P2M `M-002` | AUTHORIZED | 11-07 23:53:00 | Doublon exact au-delà du watermark |
| 3 | TX-0000000112 | P2P | INITIATED | 11-08 00:31:00 | Conservée |

Les doublons sont des copies exactes, comme ceux du producteur.

## Résultats attendus

**15 lignes − 5 invalides − 2 doublons = 8 lignes Silver**, autant
que de couples `(tx_id, status)` distincts parmi les lignes valides.

| Indicateur | Valeur |
|---|---:|
| Lignes brutes | 15 |
| Invalides (champs requis / règles métier US-12) | 2 / 3 |
| Doublons `(tx_id, status)` | 2 |
| Lignes Silver | 8 |
| P2M avec commerçant connu | 5 |
| P2M avec commerçant inconnu (`M-999`) | 1 |
| P2P (`merchant_*` à `null`) | 2 |
| `amount_band` micro / standard / eleve | 2 / 5 / 1 |
| `event_date` 2026-11-07 / 2026-11-08 | 5 / 3 |

Valeurs limites de `amount_band` : `49.99`, `50.00`, `2000.00`, `2000.01`.

### Watermark en streaming

Le watermark est calculé en fin de micro-batch sur les lignes valides :

| Après le batch | `event_time` maximal | Watermark |
|---:|---|---|
| 1 | 11-07 23:54:00 | 11-07 23:39:00 |
| 2 | 11-08 00:30:00 | 11-08 00:15:00 |

- Batch 2 : le doublon de TX-0000000101 (23:50) est postérieur au
  watermark (23:39) ; il est supprimé par l'état de déduplication.
  TX-0000000111 a du retard sur 00:30, mais le watermark courant reste
  23:39 : elle est acceptée.
- Batch 3 : le doublon de TX-0000000104 AUTHORIZED (23:53) est antérieur
  au watermark (00:15), mais sa clé est encore dans l'état : Spark
  n'évince les clés expirées (`event_time` + 15 min ≤ watermark) qu'**à la
  fin** du micro-batch. Il est donc supprimé comme doublon, et non comme
  événement tardif : `numRowsDroppedByWatermark = 0`, puis
  `numRowsRemoved = 5` (les clés du batch 1). Mesuré en ST-19-02.
- Au-delà : un doublon exact arrivant après l'éviction de sa clé est
  antérieur au watermark ; il est écarté comme tardif
  (`numRowsDroppedByWatermark`) et n'atteint pas Silver.
- Le mécanisme dépend donc du moment de l'éviction. Dans le test
  Kafka en trois vagues (ST-19-04), un micro-batch sans données évince
  les 5 clés entre les vagues 2 et 3 : le doublon de TX-0000000104 y est
  écarté comme tardif (`numRowsDroppedByWatermark = 1`). Le résultat
  Silver reste identique : 8 lignes.

En lecture batch, la déduplication s'applique à toutes les lignes
(`dropDuplicates`, sans watermark) : le résultat attendu est le même,
8 lignes.

Ne pas modifier ces fixtures sans mettre à jour ce tableau et les tests.
