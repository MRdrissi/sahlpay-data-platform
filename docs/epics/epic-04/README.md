# EPIC-04 — Kafka & Structured Streaming

Chaîne livrée : **producteur Kafka → source Structured Streaming
→ parsing JSON typé → MinIO Bronze (JSON + checkpoint)
→ agrégations avec watermark**.

## Réalisations

| User Story | Réalisation et livrables |
|---|---|
| [US-14 — Kafka Streaming](us-14-kafka-streaming.md) | Source Kafka réutilisable, publication à 20 événements/s et consommation distribuée sur trois partitions |
| [US-15 — Parsing JSON](us-15-json-streaming.md) | Parser `from_json()` sur `TRANSACTION_SCHEMA`, mode `FAILFAST` et Console Sink en append |
| [US-16 — Persistance Bronze](us-16-bronze-streaming.md) | Sink JSON append dans MinIO, checkpoint dédié et reprise validée après arrêt normal |
| [US-17 — Agrégations et watermark](us-17-aggregations-watermark.md) | Agrégations par ville et statut en mode complete, fenêtres de 5 minutes et watermark de 10 minutes |
| [US-18 — Structured Streaming](us-18-structured-streaming.md) | Modèle d'exécution, triggers, comparaison micro-batch / continuous et expérimentation des trois modes de sortie |

## Validation

| Indicateur | Résultat |
|---|---:|
| Événements publiés / consommés | 1 000 / 1 000 |
| Débit observé (cible 20 événements/s) | 20,06 événements/s |
| Distribution par partition Kafka | 337 / 331 / 332 |
| Continuité des offsets Kafka | Validée |
| Messages Kafka / lignes Bronze (lot contrôlé) | 6 / 6 |
| Reprise depuis le checkpoint après arrêt normal | Validée |
| Événements agrégés en mode complete | 751 |
| Événement à 8 minutes de retard | Accepté |
| Événement à 13 minutes de retard | Ignoré (`numRowsDroppedByWatermark = 1`) |
| Lignes émises Append / Update / Complete | 6 / 6 / 8 |

Les doublons métier et les événements tardifs sont conservés
jusqu'à la couche Bronze ; seul le watermark de l'US-17 écarte
les événements arrivés après la clôture de leur fenêtre.

### Tests automatisés

| User Story | Tests réussis |
|---|---:|
| US-14 | 16/16 |
| US-15 | 14/14 |
| US-16 | 7/7 |
| US-17 | 23/23 |
| US-18 | 3/3 |
| **Total documenté** | **63/63** |

US-14 regroupe la source Kafka, les tests métier du producteur
et son intégration Kafka. US-16 regroupe le sink Bronze et les
tests opt-in MinIO et Kafka → Bronze. Les suites réexécutées en
non-régression ne sont comptées qu'une fois.

### Limites

- Validations Bronze et modes de sortie exécutées en `local[2]` ;
  la consommation US-14 et les démonstrations US-17 utilisent
  le cluster distribué.
- Reprise validée après arrêt normal uniquement, sans panne brutale
  ni garantie exactly-once démontrée en situation d'incident.
- Continuous Processing étudié théoriquement, sans expérimentation.
- Les durées mesurées ne constituent pas un benchmark de débit.

## Réutilisation

Pipeline streaming commun :

```text
read_kafka_stream(spark) → parse_transactions(df)
    → start_bronze_sink(df) | aggregate_by_city_status(df)
                            | aggregate_with_watermark(df)
```

Topic source : `transactions` (3 partitions, `kafka:9092`)

Destination Bronze :
`s3a://lake/bronze/transactions_raw/`

Checkpoint Bronze :
`s3a://lake/checkpoints/bronze_transactions/`

Les prochains traitements doivent conserver ensemble source,
destination et checkpoint, isoler les chemins de test et fixer
`spark.sql.shuffle.partitions` avant le premier démarrage d'une
requête avec état.

Les commandes, tests, captures et limites techniques sont détaillés
dans les documentations individuelles.

[EPIC-03 — Spark SQL & DataFrames](../epic-03/README.md) ·
[Retour au projet](../../../README.md)
