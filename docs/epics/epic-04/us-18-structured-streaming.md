# US-18 — Spark Structured Streaming

## 1. Contexte et objectifs

- Projet : SahlPay Data Platform
- Epic : EPIC-04 — Structured Streaming
- Version de référence : Apache Spark 3.5.7
- API : PySpark

Cette User Story présente les principes de fonctionnement
de Spark Structured Streaming, ses modes d'exécution,
ses triggers et ses modes de sortie.

Elle complète les implémentations techniques réalisées
dans les autres User Stories de l'EPIC-04.

## 2. Modèle Structured Streaming

### 2.1. Architecture générale

Structured Streaming est un moteur de traitement
de flux construit sur Spark SQL.

Une requête streaming repose sur trois composants :

- Source : acquisition des événements entrants.
- Transformation : traitement des données avec les API
  DataFrame et Spark SQL.
- Sink : publication ou persistance des résultats.

```mermaid
flowchart LR
    A[Streaming Source] --> B[Streaming DataFrame]
    B --> C[Transformations]
    C --> D[Result Table]
    D --> E[Sink]
    C -. Progression .-> F[Checkpoint]
```

Une source streaming est déclarée avec `readStream`.
Les transformations définissent le plan de traitement.
L'appel à `writeStream.start()` déclenche son exécution.

### 2.2. Application dans SahlPay

| Composant | Implémentation SahlPay |
|---|---|
| Source | Kafka — US-14 |
| Transformation | Parsing JSON — US-15 |
| Sink | Bronze JSON dans MinIO — US-16 |
| Checkpoint | Stockage persistant MinIO — US-16 |

Le pipeline Bronze constitue une application concrète
de ce modèle.

Il reçoit les transactions Kafka, les convertit en
DataFrame structuré et les conserve dans MinIO.

La couche Bronze ne réalise ni déduplication métier
ni filtrage des événements tardifs.

## 3. Modèle de la table infinie

### 3.1. Principe

Structured Streaming représente un flux entrant
comme une table logique non bornée.

Chaque nouvel événement ajoute une ligne à cette table.

Une requête appliquée à cette table produit une table
de résultats qui évolue avec les données reçues.

Cette représentation ne signifie pas que Spark
conserve toutes les données historiques en mémoire.

Le moteur réalise un calcul incrémental et conserve
l'état nécessaire aux opérations qui en ont besoin.

### 3.2. Exemple conceptuel

Considérons les transactions suivantes :

| Micro-batch | Transaction | Ville |
|---|---|---|
| 0 | TX-001 | Rabat |
| 0 | TX-002 | Fes |
| 1 | TX-003 | Rabat |
| 1 | TX-004 | Tanger |
| 2 | TX-005 | Fes |
| 2 | TX-006 | Rabat |

La requête suivante calcule le nombre cumulé
de transactions par ville :

```python
result_df = transactions_df.groupBy("city").count()
```

Évolution de la table logique de résultats :

| Ville | Après batch 0 | Après batch 1 | Après batch 2 |
|---|---:|---:|---:|
| Rabat | 1 | 2 | 3 |
| Fes | 1 | 1 | 2 |
| Tanger | — | 1 | 1 |

Spark actualise les résultats à partir des nouveaux
événements et de l'état de l'agrégation.

Les valeurs présentées dans cet exemple sont
illustratives et ne constituent pas encore des
résultats expérimentaux.

## 4. Micro-batch Processing

### 4.1. Principe

Le micro-batch constitue le mode d'exécution
standard de Structured Streaming.

Spark traite les données disponibles sous forme
de petits lots successifs.

Pour une requête Kafka vers un sink fichier,
un micro-batch comporte notamment :

1. La détermination des offsets à traiter.
2. L'enregistrement de la progression prévue.
3. L'exécution des transformations.
4. L'écriture des résultats dans le sink.
5. La confirmation de la réussite du micro-batch.

```mermaid
flowchart LR
    A[Incoming Events] --> B[Micro-batch 0]
    A --> C[Micro-batch 1]
    A --> D[Micro-batch 2]
    B --> E[Output 0]
    C --> F[Output 1]
    D --> G[Output 2]
```

Les micro-batches d'une même requête sont
traités successivement.

### 4.2. Trigger par défaut

Sans trigger explicite, Spark utilise le moteur
micro-batch et déclenche le traitement dès que
possible lorsque des données sont disponibles.

```python
query = (
    streaming_df.writeStream
    .format("console")
    .outputMode("append")
    .start()
)
```

### 4.3. Trigger ProcessingTime

Le trigger `processingTime` définit un intervalle
de déclenchement pour les micro-batches.

```python
query = (
    streaming_df.writeStream
    .format("console")
    .outputMode("append")
    .trigger(processingTime="5 seconds")
    .start()
)
```

Si le traitement précédent dépasse l'intervalle
prévu, Spark démarre le suivant dès que possible.

L'intervalle ne garantit donc pas une durée
fixe de traitement ni une latence maximale.

### 4.4. Trigger AvailableNow

Le trigger `availableNow` traite les données disponibles
au début de l'exécution, éventuellement en plusieurs
micro-batches, puis termine automatiquement la requête.

```python
query = (
    streaming_df.writeStream
    .format("console")
    .outputMode("append")
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()
```

Ce trigger facilite les expérimentations reproductibles
et les traitements streaming à durée limitée.

Dans l'US-16, il a permis de vérifier la persistance
Bronze et la reprise du traitement depuis un checkpoint
entre deux publications Kafka contrôlées.

Voir [US-16 — Bronze Streaming](us-16-bronze-streaming.md).

## 5. Continuous Processing

### 5.1. Principe

Continuous Processing est un mode expérimental
disponible dans Spark 3.5.7.

Il repose sur des tâches de longue durée qui
traitent les événements au fil de leur arrivée.

Il vise une latence inférieure à celle du moteur
micro-batch, avec des garanties différentes.

### 5.2. Syntaxe PySpark

Exemple utilisant une source `rate` et une projection
sans agrégation :

```python
rate_df = (
    spark.readStream
    .format("rate")
    .option("rowsPerSecond", 5)
    .option("numPartitions", 1)
    .load()
)

query = (
    rate_df.select("value")
    .writeStream
    .format("console")
    .outputMode("append")
    .trigger(continuous="1 second")
    .start()
)
```

L'intervalle d'une seconde correspond à la fréquence
de checkpointing de la progression, et non à un
intervalle de création de micro-batches.

Cet exemple illustre la syntaxe du traitement continu.
Il ne constitue pas un benchmark exécuté dans SahlPay.

Une requête continue doit être arrêtée explicitement
lorsqu'elle n'est plus nécessaire.

```python
query.stop()
```

### 5.3. Limitations dans Spark 3.5.7

Le moteur continu présente plusieurs restrictions :

- Les agrégations et jointures ne sont pas prises
  en charge.
- Les projections et filtres sont pris en charge.
- Les sources compatibles sont Kafka et rate.
- Les sinks compatibles incluent Kafka, memory
  et console.
- Les sinks fichiers JSON et Parquet ne sont pas
  pris en charge.
- L'utilisation de foreachBatch est incompatible
  avec le moteur continu.
- Les tâches de lecture nécessitent suffisamment
  de ressources pour fonctionner en parallèle.
- Les tâches échouées ne sont pas automatiquement
  relancées par ce moteur ; la requête doit être
  redémarrée depuis son checkpoint.

## 6. Comparaison des modes d'exécution

| Critère | Micro-batch | Continuous |
|---|---|---|
| Statut | Standard | Expérimental |
| Exécution | Lots successifs | Tâches permanentes |
| Latence minimale indicative | Environ 100 ms | Environ 1 ms |
| Garantie | Exactly-once sous conditions | At-least-once |
| Agrégations | Oui, sous conditions | Non |
| Jointures streaming | Oui, sous conditions | Non |
| Source Kafka | Oui | Oui |
| Source fichiers | Oui | Non |
| Sink fichiers | Oui | Non |
| Sink Kafka | Oui | Oui |
| foreachBatch | Oui | Non |
| Compatibilité Bronze SahlPay | Oui | Non |

Les latences indiquées sont des ordres de grandeur
issus de la documentation Spark, et non des mesures
réalisées sur notre infrastructure.

### 6.1. Garanties de traitement

**Exactly-once :**

Le résultat logique d'un événement n'est appliqué
qu'une seule fois, sous réserve d'une source rejouable,
d'un checkpoint exploitable et d'un sink compatible
avec cette garantie.

Le moteur peut réexécuter certaines opérations
internes lors d'une reprise.

**At-least-once :**

Un événement peut être traité plusieurs fois,
notamment lors d'une reprise après un incident.

La garantie de bout en bout dépend également du sink.
Par exemple, une écriture vers Kafka peut produire
des doublons.

Les doublons métier volontairement présents dans
la source ne doivent pas être confondus avec les
doublons techniques introduits lors d'une reprise.

### 6.2. Choix pour SahlPay

Le moteur micro-batch est retenu pour le pipeline
Bronze car il est compatible avec l'écriture JSON
dans MinIO via S3A.

Il permet également d'utiliser les agrégations
nécessaires aux futurs traitements analytiques.

Les tests de l'US-16 ont démontré une reprise réussie
après un arrêt normal, avec conservation des
événements bruts.

Ils ne constituent toutefois pas une démonstration
exhaustive de la tolérance aux pannes brutales.

## 7. Références

- [Apache Spark 3.5.7 — Structured Streaming Programming Guide](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html)
- [Apache Spark 3.5.7 — Trigger API](https://spark.apache.org/docs/3.5.7/api/java/org/apache/spark/sql/streaming/Trigger.html)
- [Apache Spark 3.5.7 — DataStreamWriter API](https://spark.apache.org/docs/3.5.7/api/scala/org/apache/spark/sql/streaming/DataStreamWriter.html)
- [SahlPay — Documentation US-16](us-16-bronze-streaming.md)
