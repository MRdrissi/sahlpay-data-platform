# Modèle métier du backend

Contrat des entités `Transaction` et `Merchant` et de la machine d'états des statuts. Implémentation : [`services/backend/app/domain/`](../backend/app/domain). Les règles reprennent celles du nettoyage Silver ([`filter_business_values`](../../spark/batch/us12_cleaning.py)) et du [producteur](../../producer/config.py) ; `tests/test_domain_alignment.py` fait échouer les tests en cas de divergence.

## Transaction

Un enregistrement représente **un état** d'un paiement. Les champs, leur nom et leur ordre sont ceux de `TRANSACTION_SCHEMA` ([`dataframe_loader.py`](../../spark/batch/dataframe_loader.py)).

| Champ | Type | Règle |
|---|---|---|
| `tx_id` | texte | obligatoire, non vide ; identique pour tous les états d'un paiement. Le backend génère `TX-` + 32 caractères hexadécimaux (UUID) pour ne jamais réutiliser un identifiant du simulateur (`TX-0000000001`) |
| `type` | `P2M` \| `P2P` | paiement commerçant ou transfert entre portefeuilles |
| `payer_wallet` | texte | préfixe `W-` |
| `payee_id` | texte | préfixe `M-` si `P2M`, `W-` si `P2P` |
| `device_id` | texte | préfixe `D-` (ex. `D-10001`, `D-FRAUD-SHARED-000`) |
| `city` | énumération | Casablanca, Rabat, Marrakech, Tanger, Fes, Meknes, Agadir, Oujda, Kenitra, Tetouan |
| `channel` | `APP` \| `USSD` \| `QR` | |
| `status` | énumération | voir la machine d'états |
| `amount_mad` | décimal (18, 2) | strictement positif, deux décimales au plus |
| `event_time` | horodatage | fuseau horaire obligatoire, converti en UTC |

Les champs inconnus sont refusés. Seuls les préfixes sont contrôlés, comme dans Silver : imposer un format plus strict rejetterait des événements que le producteur émet.

## Merchant

Champs de `MERCHANT_SCHEMA`, dans le même ordre :

| Champ | Type | Règle |
|---|---|---|
| `merchant_id` | texte | préfixe `M-` |
| `name` | texte | obligatoire, non vide |
| `city` | énumération | mêmes villes que les transactions |
| `category` | énumération | epicerie, carburant, telecom, restauration, pharmacie, e-commerce |
| `latitude` | réel | entre -90 et 90 |
| `longitude` | réel | entre -180 et 180 |

## Machine d'états

```mermaid
stateDiagram-v2
    [*] --> INITIATED
    INITIATED --> AUTHORIZED
    INITIATED --> REJECTED
    AUTHORIZED --> COMPLETED
    AUTHORIZED --> REJECTED
    COMPLETED --> REVERSED
    REJECTED --> [*]
    REVERSED --> [*]
```

Toute autre transition est refusée : `is_allowed_transition(current, target)` (fonction pure, [`transitions.py`](../backend/app/domain/transitions.py)) renvoie `False`. `REJECTED` et `REVERSED` sont des statuts finaux. Chaque changement d'état produit un nouvel enregistrement ; la clé `(tx_id, status)` identifie donc un état de manière unique, ce qui correspond à la déduplication Silver.
