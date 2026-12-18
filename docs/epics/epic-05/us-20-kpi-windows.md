# US-20 — KPI streaming : tumbling, sliding et session windows

## 1. Objectif

Transformer les transactions Silver de l'US-19 en indicateurs métier
calculés par fenêtres temporelles avec Spark Structured Streaming.

Trois familles de KPI sont produites :

- Fenêtres tumbling de 10 minutes par ville.
- Fenêtres sliding de 10 minutes avec un pas de 5 minutes par ville.
- Fenêtres session par portefeuille, avec un délai d'inactivité
  configurable de 5 minutes par défaut.

Les trois agrégations utilisent un watermark de 10 minutes sur
`event_time` et produisent des résultats compatibles avec le mode
`append`.

La persistance des KPI dans Gold avec Delta Lake relève de l'US-21.

```mermaid
flowchart TD
    S[Silver streaming - US-19]
    S --> T[Tumbling par ville]
    S --> W[Sliding par ville]
    S --> X[Session par portefeuille]
    T --> G[Gold Delta Lake - US-21]
    W --> G
    X --> G
```

## 2. Livrables

| Sous-tâche | Livrable |
|---|---|
| ST-20-01 | [Contrats et métriques KPI](../../../spark/streaming/us20_kpi_contract.py) |
| ST-20-02 | [Agrégations tumbling](../../../spark/streaming/us20_tumbling.py) |
| ST-20-03 | [Agrégations sliding](../../../spark/streaming/us20_sliding.py) |
| ST-20-04 | [Agrégations session](../../../spark/streaming/us20_session.py) |
| ST-20-05 | [Démonstration Kafka](../../../spark/streaming/run_us20_kpi_console.py) et documentation |

### Contrat d'entrée

Les fonctions réutilisent `SILVER_CLEAN_SCHEMA` défini dans
le [contrat Silver US-19](../../../spark/streaming/silver_contract.py).

Les colonnes d'entrée et leurs types sont vérifiés.
L'ordre des colonnes et les métadonnées de nullabilité ne sont
pas imposés afin de rester compatibles avec les lectures Parquet.

### Métriques communes

Les trois premières métriques réutilisent `amount_metrics()` de
l'[US-17](../epic-04/us-17-aggregations-watermark.md).

| Métrique | Description | Type Spark |
|---|---|---|
| `event_count` | Nombre d'événements | Long |
| `total_mad` | Montant total | Decimal(28,2) |
| `average_mad` | Montant moyen | Decimal(18,2) |
| `completed_count` | Nombre d'événements COMPLETED | Long |
| `rejected_count` | Nombre d'événements REJECTED | Long |
| `rejection_rate` | Pourcentage d'événements rejetés | Decimal(5,2) |

Le taux de rejet est calculé comme suit :

```text
rejection_rate = rejected_count / event_count × 100
```

Les moyennes et taux sont arrondis à deux décimales selon HALF_UP.
Sur un groupe vide, le taux de rejet est null.

Les métriques portent sur les événements Silver, et non sur les
identifiants de transaction distincts. Les différents états d'une
même transaction peuvent donc contribuer aux agrégations.

Les montants incluent tous les événements valides de la fenêtre,
quel que soit leur statut.

### Configuration des fenêtres

| Paramètre | Valeur par défaut |
|---|---|
| Colonne temporelle | `event_time` |
| Watermark KPI | 10 minutes |
| Tumbling | 10 minutes |
| Sliding | 10 minutes |
| Pas sliding | 5 minutes |
| Session gap | 5 minutes |
| Fuseau horaire de validation | UTC |
| Mode de sortie validé | `append` |

### Contrats de sortie

Les agrégations tumbling et sliding respectent respectivement
`KPI_CITY_TUMBLING_SCHEMA` et `KPI_CITY_SLIDING_SCHEMA`.

Elles contiennent :

```text
window_start
window_end
city
event_count
total_mad
average_mad
completed_count
rejected_count
rejection_rate
```

Les agrégations session respectent `WALLET_SESSION_SCHEMA` :

```text
session_start
session_end
payer_wallet
session_duration_seconds
event_count
total_mad
average_mad
completed_count
rejected_count
rejection_rate
```

La durée de session correspond à la différence entre son début
et sa fin au sens de Spark. Elle inclut le délai d'inactivité
final et ne correspond pas uniquement au temps d'activité
effective du portefeuille.

## 3. Utilisation

### Prérequis

- Spark / PySpark 3.5.7.
- Java 17 pour les tests locaux.
- Python 3.11 dans l'environnement local utilisé pour le projet.
- Docker Desktop pour la démonstration Kafka.

### Tests automatisés

Depuis la racine du dépôt, sous PowerShell :

```powershell
.\.venv\Scripts\Activate.ps1

$tests = @(
    "test_us20_kpi_contract.py",
    "test_us20_tumbling.py",
    "test_us20_sliding.py",
    "test_us20_session.py"
)

foreach ($test in $tests) {
    python -m unittest discover -s spark/streaming/tests -p $test -v

    if ($LASTEXITCODE -ne 0) {
        throw "Tests failed: $test"
    }
}
```

Les tests utilisent Spark en mode `local[2]`. Ils ne
nécessitent ni Kafka, ni MinIO.

En cas de conflit avec une autre installation Java sous Windows,
configurer temporairement la session PowerShell pour utiliser
le JDK 17 installé sur la machine.

```powershell
$env:JAVA_HOME = "C:\Program Files\Java\jdk-17"
$env:Path = "$env:JAVA_HOME\bin;$env:Path"

$env:PYSPARK_PYTHON = (Get-Command python).Source
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:SPARK_LOCAL_IP = "127.0.0.1"
```

Adapter le chemin Java à l'installation locale.

### Démonstration sur Kafka

Démarrer les services nécessaires :

```powershell
docker compose up -d kafka kafka-init jupyter

docker compose ps -a
```

Créer un topic isolé :

```powershell
$runId = [guid]::NewGuid().ToString("N")
$topic = "sahlpay-us20-test-$runId"

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic $topic --partitions 1 --replication-factor 1
```

Lancer la démonstration :

```powershell
docker compose exec -T `
    -e PYTHONPATH=/home/spark:/opt/spark/python `
    jupyter /opt/spark/bin/spark-submit `
    --master "local[2]" `
    --conf spark.ui.showConsoleProgress=false `
    /home/spark/spark/streaming/run_us20_kpi_console.py `
    --topic $topic
```

Le script publie lui-même un lot déterministe de transactions.

Ne pas lancer le producteur aléatoire en parallèle sur ce topic.

La démonstration utilise le parser de l'US-15, les transformations
de validation, déduplication et enrichissement de l'US-19, puis
une zone Silver Parquet temporaire.

Trois requêtes streaming indépendantes lisent cette zone et
calculent les KPI en mode append avec le trigger `availableNow`.

Le topic de test est conservé. Un nouveau topic doit être créé
pour chaque exécution.

Les fichiers Parquet et checkpoints temporaires sont isolés
des chemins d'exploitation.

## 4. Validation

Validation réalisée le 18 décembre 2026.

### Tests automatisés

| Suite | Résultat |
|---|---:|
| [Contrat KPI](../../../spark/streaming/tests/test_us20_kpi_contract.py) | 9/9 |
| [Tumbling](../../../spark/streaming/tests/test_us20_tumbling.py) | 5/5 |
| [Sliding](../../../spark/streaming/tests/test_us20_sliding.py) | 5/5 |
| [Session](../../../spark/streaming/tests/test_us20_session.py) | 6/6 |
| **Total** | **25/25** |

Les tests couvrent notamment :

- Les schémas et types numériques.
- Les métriques et les arrondis.
- Les cas limites du taux de rejet.
- Les frontières des fenêtres.
- Le chevauchement des fenêtres sliding.
- La fusion et la séparation des sessions.
- Le paramétrage du délai de session.
- Le rejet d'événements trop tardifs pour une fenêtre tumbling.
- La compatibilité avec le mode append.

### Comparaison des trois modèles

| Critère | Tumbling | Sliding | Session |
|---|---|---|---|
| Durée | Fixe | Fixe | Variable |
| Chevauchement | Non | Oui | Non, par portefeuille |
| Appartenance d'un événement | Une fenêtre | Deux fenêtres avec la configuration retenue | Une session |
| Regroupement | Ville | Ville | Portefeuille |
| Fermeture | Fin de fenêtre et watermark | Fin de fenêtre et watermark | Fin de session et watermark |
| Modes compatibles | Append, Update, Complete | Append, Update, Complete | Append, Complete |
| Mode testé | Append | Append | Append |

Le mode update n'est pas pris en charge pour les agrégations
session en Structured Streaming dans Spark 3.5.7.

### Jeu de référence

Le scénario commun contient six événements métier.

Deux événements sentinelles supplémentaires permettent de faire
progresser le watermark et de finaliser les fenêtres du jeu
de référence sans attendre dix minutes en temps réel.

Un doublon exact est également publié pour vérifier l'intégration
avec la déduplication Silver.

### Démonstration Kafka

| Indicateur | Attendu | Observé |
|---|---:|---:|
| Messages Kafka | 9 | 9 |
| Lignes Silver après déduplication | 8 | 8 |
| Événements métier de référence | 6 | 6 |
| Lignes KPI tumbling finalisées | 4 | 4 |
| Lignes KPI sliding finalisées | 8 | 8 |
| Lignes KPI session finalisées | 4 | 4 |

La comparaison des résultats avec les valeurs de référence
précalculées est réussie pour les trois modèles.

```text
Overall validation: SUCCESS
```

Sur les six événements métier, la somme des effectifs est de
6 pour tumbling, 12 pour sliding et 6 pour session.

Les occurrences supplémentaires de sliding correspondent
au chevauchement des fenêtres et ne constituent pas des
doublons accidentels.

### Gestion du watermark et limites

Le watermark est fondé sur la progression de `event_time`
et non directement sur l'horloge système.

Le délai de déduplication Silver de 15 minutes est distinct
du watermark KPI de 10 minutes.

La démonstration Kafka utilise Spark en `local[2]` dans le
conteneur Jupyter et du Parquet temporaire. Elle valide les
calculs et l'intégration fonctionnelle, mais ne constitue ni
un benchmark distribué ni une validation de la persistance
Gold en production.

Les tests des reprises après panne et des garanties
exactly-once relèvent de l'US-22.

## 5. Réutilisation

Les fonctions publiques disponibles pour l'US-21 sont :

```python
from spark.streaming.us20_tumbling import aggregate_city_tumbling
from spark.streaming.us20_sliding import aggregate_city_sliding
from spark.streaming.us20_session import aggregate_wallet_sessions
```

Les trois fonctions acceptent un DataFrame batch ou streaming
conforme au contrat Silver.

Elles retournent un DataFrame agrégé sans démarrer de requête
streaming et sans configurer de sink.

Exemple d'utilisation depuis Silver :

```python
from spark.streaming.silver_contract import (
    SILVER_CLEAN_PATH,
    SILVER_CLEAN_SCHEMA,
)

silver = (
    spark.readStream
    .schema(SILVER_CLEAN_SCHEMA)
    .parquet(SILVER_CLEAN_PATH)
)

tumbling = aggregate_city_tumbling(silver)
sliding = aggregate_city_sliding(silver)
sessions = aggregate_wallet_sessions(silver)
```

L'US-21 devra persister ces résultats dans trois tables Delta
Gold, avec des checkpoints propres à chaque requête et le
mode append.

Les résultats Gold pourront ensuite être exploités par le
dashboard analytique de l'US-33.

### Référence technique

- [Spark 3.5.7 — Structured Streaming Programming Guide](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html)