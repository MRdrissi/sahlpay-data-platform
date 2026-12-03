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
    C -.-> F[Checkpoint]
    E -.-> F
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
| Agrégations streaming | Agrégations par ville et statut — US-17 |
| Gestion des événements tardifs | Watermark de 10 minutes — US-17 |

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

Cet exemple conceptuel utilise le même jeu de données
que les expérimentations de la section 8. La table
ci-dessus représente l'état logique cumulé, pas
nécessairement les lignes émises par chaque mode.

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
    A[Micro-batch 0] --> B[Output and commit 0]
    B --> C[Micro-batch 1]
    C --> D[Output and commit 1]
    D --> E[Micro-batch 2]
    E --> F[Output and commit 2]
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
- Les projections et filtres sont pris en charge,
  sauf certaines fonctions temporelles telles que
  `current_timestamp()` et `current_date()`.
- Les sources compatibles sont Kafka et rate.
- Les sinks compatibles incluent Kafka, memory
  et console.
- Les sinks fichiers JSON et Parquet ne sont pas
  pris en charge.
- Pour les requêtes sans agrégation étudiées ici,
  le mode de sortie Append est approprié.
- L'utilisation de `foreachBatch` est incompatible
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

Un événement est traité au moins une fois lorsque
la reprise aboutit, mais peut être traité plusieurs fois,
notamment après un incident.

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

## 7. Les modes de sortie (Output Modes)

### 7.1. Principe

Le mode de sortie détermine quelles lignes de la table
logique de résultats sont transmises au sink après
chaque déclenchement.

Il ne doit pas être confondu avec le trigger :

- Trigger : quand et comment exécuter le traitement.
- Output mode : quelles lignes transmettre au sink.

### 7.2. Comparaison des trois modes

| Critère | Append | Update | Complete |
|---|---|---|---|
| Lignes émises | Nouvelles lignes définitives | Lignes nouvelles ou modifiées | Toute la table de résultats |
| Lignes inchangées réémises | Non | Non | Oui |
| Requête sans agrégation | Oui | Oui | Non |
| Agrégation globale sans watermark | Non | Oui | Oui |
| Agrégation temporelle avec watermark compatible | Oui | Oui | Oui |
| Cas d'utilisation | Archivage des événements | Actualisation incrémentale | Snapshot des agrégations |

Sans agrégation, Update produit les mêmes nouvelles
lignes qu'Append.

Pour une agrégation globale par ville, les résultats
peuvent être modifiés indéfiniment par de nouveaux
événements. Append n'est donc pas compatible avec
cette requête.

Avec une agrégation temporelle et un watermark
correctement défini sur la colonne de temps utilisée
par l'agrégation, Append émet les résultats lorsque
le watermark permet de finaliser les fenêtres.

Complete conserve l'intégralité de l'état agrégé.
Le watermark ne permet pas d'éliminer cet état comme
dans les modes Append et Update compatibles.

### 7.3. Syntaxe PySpark

Mode Append :

```python
query = (
    streaming_df.select("tx_id", "city")
    .writeStream
    .outputMode("append")
    .format("console")
    .start()
)
```

Mode Update :

```python
query = (
    streaming_df.groupBy("city").count()
    .writeStream
    .outputMode("update")
    .format("console")
    .start()
)
```

Mode Complete :

```python
query = (
    streaming_df.groupBy("city").count()
    .writeStream
    .outputMode("complete")
    .format("console")
    .start()
)
```

### 7.4. Compatibilité des sinks dans Spark 3.5.7

| Sink | Append | Update | Complete |
|---|:---:|:---:|:---:|
| Fichiers JSON / Parquet | Oui | Non | Non |
| Console | Oui | Oui | Oui |
| Kafka | Oui | Oui | Oui |
| ForeachBatch | Oui | Oui | Oui |
| Memory | Oui | Non | Oui |

La compatibilité du sink ne dispense pas de vérifier
celle de la requête elle-même.

Le mode de sortie ne définit pas automatiquement
la stratégie de mise à jour du système de destination.

Par exemple, Update avec un sink Kafka publie les
résultats modifiés, mais ne remplace pas automatiquement
les anciens messages.

Avec `foreachBatch`, la logique d'écriture est définie
par le développeur. Les garanties de persistance
dépendent de cette implémentation : par défaut,
l'écriture est at-least-once. Une déduplication ou
une écriture idempotente fondée sur `batchId` peut
permettre une garantie exactly-once côté destination.
`foreachBatch` ne fonctionne pas en mode continu.
Console et Memory sont destinés au débogage, pas à
la persistance durable des résultats.

## 8. Expérimentations reproductibles

### 8.1. Objectif

Comparer les résultats réellement produits par Spark
pour les trois modes de sortie après plusieurs
micro-batches.

Les expérimentations sont indépendantes du pipeline
principal de SahlPay et n'utilisent ni Kafka ni MinIO.

### 8.2. Environnement

- Apache Spark 3.5.7.
- PySpark dans le conteneur Jupyter.
- Exécution locale avec deux threads : local[2].
- Source streaming : fichiers JSON.
- Trois fichiers de deux événements chacun.
- Un fichier par micro-batch.
- Trigger AvailableNow.
- Sink ForeachBatch.
- Checkpoints temporaires et isolés.
- Validation automatique avec unittest.

### 8.3. Fichiers sources

- [Implémentation des expérimentations](../../../spark/streaming/experiments/us18_output_modes.py)
- [Tests des modes de sortie](../../../spark/streaming/tests/test_us18_output_modes.py)

Les dates de modification des fichiers sources
sont définies explicitement afin de garantir leur
ordre de traitement.

ForeachBatch permet de collecter les lignes réellement
émises par chaque micro-batch.

### 8.4. Données d'entrée

| Batch | Transaction | Ville |
|---|---|---|
| 0 | TX-001 | Rabat |
| 0 | TX-002 | Fes |
| 1 | TX-003 | Rabat |
| 1 | TX-004 | Tanger |
| 2 | TX-005 | Fes |
| 2 | TX-006 | Rabat |

Chaque expérimentation traite exactement six événements.

### 8.5. Résultats du mode Append

Requête utilisée :

```python
streaming_df.select("tx_id", "city")
```

| Batch | Lignes émises |
|---|---|
| 0 | TX-001 / Rabat ; TX-002 / Fes |
| 1 | TX-003 / Rabat ; TX-004 / Tanger |
| 2 | TX-005 / Fes ; TX-006 / Rabat |

- Micro-batches : 3.
- Événements entrants : 6.
- Lignes émises : 6.
- Validation : réussie.

Seules les nouvelles transactions sont transmises
au sink.

![Validation Append](../../screenshots/epic-04/us-18/01-append-mode.png)

### 8.6. Résultats du mode Update

Requête utilisée :

```python
streaming_df.groupBy("city").count()
```

| Batch | Fes | Rabat | Tanger |
|---|---:|---:|---:|
| 0 | 1 | 1 | — |
| 1 | — | 2 | 1 |
| 2 | 2 | 3 | — |

Le symbole — indique qu'aucune ligne n'est émise
pour cette ville dans le micro-batch concerné.

- Micro-batches : 3.
- Événements entrants : 6.
- Lignes émises : 6.
- Validation : réussie.

Seuls les compteurs nouveaux ou modifiés sont
transmis au sink.

Par exemple, Fes n'est pas réémise au batch 1,
car son compteur n'a pas changé.

![Validation Update](../../screenshots/epic-04/us-18/02-update-mode.png)

### 8.7. Résultats du mode Complete

Requête utilisée :

```python
streaming_df.groupBy("city").count()
```

| Batch | Fes | Rabat | Tanger |
|---|---:|---:|---:|
| 0 | 1 | 1 | — |
| 1 | 1 | 2 | 1 |
| 2 | 2 | 3 | 1 |

- Micro-batches : 3.
- Événements entrants : 6.
- Lignes émises : 8.
- Validation : réussie.

Toute la table agrégée est transmise au sink,
y compris les lignes dont les valeurs sont inchangées.

![Validation Complete](../../screenshots/epic-04/us-18/03-complete-mode.png)

### 8.8. Comparaison expérimentale

| Indicateur | Append | Update | Complete |
|---|---:|---:|---:|
| Événements entrants | 6 | 6 | 6 |
| Micro-batches | 3 | 3 | 3 |
| Lignes émises au batch 0 | 2 | 2 | 2 |
| Lignes émises au batch 1 | 2 | 2 | 3 |
| Lignes émises au batch 2 | 2 | 2 | 3 |
| Total des lignes émises | 6 | 6 | 8 |
| Test automatique | PASS | PASS | PASS |

Les huit lignes du mode Complete ne représentent
pas huit transactions distinctes.

Elles correspondent aux snapshots successifs
de la table agrégée.

Update et Complete effectuent ici la même agrégation,
mais diffèrent dans les lignes transmises au sink.

Append utilise volontairement une projection sans
agrégation, car l'agrégation globale étudiée n'est
pas compatible avec ce mode.

Les volumes de sortie ne constituent donc pas
une comparaison de performances des trois modes.

### 8.9. Reproduction des expérimentations

Depuis la racine du dépôt, démarrer Jupyter si nécessaire :

```powershell
docker compose up -d --no-deps jupyter
```

Compiler les fichiers Python :

```powershell
python -m py_compile `
    .\spark\streaming\experiments\us18_output_modes.py `
    .\spark\streaming\tests\test_us18_output_modes.py
```

Exécuter les tests dans l'environnement Spark :

```powershell
docker compose exec -T `
    -e "PYTHONPATH=/home/spark:/opt/spark/python" `
    -w /home/spark `
    jupyter /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --conf spark.driver.host=127.0.0.1 `
    --conf spark.driver.bindAddress=127.0.0.1 `
    --conf spark.pyspark.python=python3 `
    --conf spark.pyspark.driver.python=python3 `
    /home/spark/spark/streaming/tests/test_us18_output_modes.py
```

Bilan de validation : les trois tests ont réussi.
À la reproduction, unittest doit afficher `OK` après
l'exécution des trois tests. La durée dépend de
l'environnement.

Les tests vérifient les effectifs, les identifiants
des micro-batches, les colonnes, le contenu exact
des résultats et la terminaison des requêtes.

## 9. Synthèse et application dans SahlPay

### 9.1. Correspondance avec les User Stories

| Concept | Application dans le projet |
|---|---|
| Source streaming Kafka | US-14 |
| Parsing JSON et sortie Append | US-15 |
| Persistance Bronze JSON | US-16 |
| Checkpoint et reprise | US-16 |
| Agrégations par ville et statut | US-17 |
| Affichage des agrégations en Complete | US-17 |
| Watermark et événements tardifs | US-17 |
| Comparaison des trois modes de sortie | US-18 |

### 9.2. Choix des modes pour SahlPay

Le mode Append est adapté à la couche Bronze,
car chaque événement reçu doit être conservé
sans modification des événements précédents.

Le mode Update est adapté à une consommation
incrémentale des résultats agrégés, à condition
que le système destinataire gère correctement
les mises à jour.

Le mode Complete est adapté à la consultation
de petites tables agrégées, par exemple pour
la démonstration des compteurs par ville et statut.

Le moteur micro-batch est retenu pour le pipeline
principal en raison de sa compatibilité avec les
sinks fichiers, les checkpoints et les agrégations.

### 9.3. Limitations des expérimentations

- Exécution locale et non distribuée sur les Workers.
- Jeu de données volontairement réduit.
- Schéma simplifié à deux champs.
- Source fichiers et checkpoints temporaires.
- Aucune mesure comparative de latence ou de débit.
- Continuous Processing étudié théoriquement,
  sans expérimentation dans cette User Story.
- Aucune simulation de panne brutale.
- ForeachBatch utilisé pour observer les résultats,
  et non comme sink de production.

### 9.4. Conclusion

Structured Streaming représente les flux entrants
comme des tables logiques non bornées et permet
leur traitement incrémental.

Le trigger détermine le mode de déclenchement du
traitement, tandis que l'output mode détermine les
lignes transmises au sink.

Les trois expérimentations réalisées confirment
les différences entre Append, Update et Complete
sur plusieurs micro-batches.

Le choix d'un mode dépend de la nature de la
requête, des besoins fonctionnels, des garanties
attendues et des capacités du sink.

## 10. Références

- [Apache Spark 3.5.7 — Structured Streaming Programming Guide](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html)
- [Apache Spark 3.5.7 — Trigger API](https://spark.apache.org/docs/3.5.7/api/java/org/apache/spark/sql/streaming/Trigger.html)
- [Apache Spark 3.5.7 — DataStreamWriter API](https://spark.apache.org/docs/3.5.7/api/scala/org/apache/spark/sql/streaming/DataStreamWriter.html)
- [SahlPay — Documentation US-16](us-16-bronze-streaming.md)
- [SahlPay — Documentation US-17](us-17-aggregations-watermark.md)
