# US-02 — Producteur de transactions

## Objectif

Générer les événements P2M/P2P utilisés par le batch, le streaming et les analyses de graphes.

## Livrables

- [Package producer](../../../producer/producer.py) : CLI `python -m producer`, modes `file` et `kafka` ; dépendance `kafka-python==3.0.12`.
- [Guide d'installation et d'exécution](../../../producer/README.md), [tests métier](../../../producer/tests/test_producer.py) et [validateur JSONL](../../../producer/validation/validate_history.py).
- Fichiers générés non versionnés : `data/transactions_history.jsonl` et `data/merchants.json` (300 commerçants).

Contrat commun : JSON UTF-8, un événement par ligne en mode fichier ; dix champs, sans champ d'heure d'arrivée.

| Champ | Contrat |
|---|---|
| `tx_id` | Chaîne `TX-` suivie de 10 chiffres ; doublons intentionnels de même `(tx_id, status)` |
| `type` | `P2M` ou `P2P` |
| `payer_wallet`, `device_id` | Identifiants chaînes `W-…`, `D-…` |
| `payee_id` | `M-…` pour P2M, `W-…` pour P2P |
| `city` | Rabat, Casablanca, Marrakech, Fes, Tanger, Agadir, Meknes, Oujda, Tetouan, Kenitra |
| `channel` | `APP`, `QR`, `USSD` |
| `status` | `INITIATED`, `AUTHORIZED`, `COMPLETED`, `REJECTED`, `REVERSED` |
| `amount_mad` | Nombre JSON positif et fini, montants générés au centime |
| `event_time` | Chaîne ISO 8601 UTC, suffixe `Z` dans le générateur |

Le référentiel est un tableau JSON de 300 `merchant_id` uniques, avec `name`, `city`, `category`, `latitude`, `longitude`. Il est créé s'il est absent, puis réutilisé tel quel.

## Utilisation

Suivre le [README du producteur](../../../producer/README.md) pour Python 3.11, l'environnement virtuel, les commandes File/Kafka et les options. Les valeurs par défaut sont 50 000 événements File, graine 42, période de 14 400 s ; Kafka publie à 20 événements/s sur `transactions`, avec `tx_id` comme clé et `acks=all`, `retries=5`.

Le mode File remplace le fichier de sortie. Sans `--start-time`, la période commence quatre heures avant le lancement ; la génération ne dure pas quatre heures. Pour reproduire exactement Bronze, utiliser les paramètres fixes d'[US-06](../epic-02/us-06-bronze-history.md#utilisation).

## Validation

Le guide fournit la commande `unittest` (10 tests métier) et le contrôle réel Kafka producteur/consommateur. Les tests métier seuls ne prouvent pas la livraison Kafka.

Sur le lot de référence : **50 000 événements, 49 000 `tx_id` uniques, 1 000 doublons**. Environ 5 % des événements sont retardés de 1 à 900 s par rapport à leur arrivée simulée ; ils peuvent précéder le début de la période. Le validateur vérifie champs, types, valeurs métier, UTC et effectif, puis affiche les doublons ; il ne vérifie pas à lui seul leur proportion ni les retards.

## Réutilisation

Conserver les doublons et retards dans Bronze. Les scénarios injectés (appareil partagé, cycle P2P, compte collecteur) sont des signaux simulés pour les graphes, sans conclusion automatique de fraude. Le générateur produit des événements isolés et des copies ; ne pas supposer un cycle complet des cinq statuts par transaction. Un redémarrage réutilise la numérotation des identifiants : le flux n'offre pas une unicité globale entre exécutions.
