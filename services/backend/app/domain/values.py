"""Allowed business values shared by the backend contracts.

They must match the Silver cleaning rules
(spark/batch/us12_cleaning.py) and the producer configuration
(producer/config.py); tests/test_domain_alignment.py enforces it.
"""

from enum import StrEnum


class TransactionType(StrEnum):
    P2P = "P2P"
    P2M = "P2M"


class Channel(StrEnum):
    APP = "APP"
    USSD = "USSD"
    QR = "QR"


class TransactionStatus(StrEnum):
    INITIATED = "INITIATED"
    AUTHORIZED = "AUTHORIZED"
    COMPLETED = "COMPLETED"
    REJECTED = "REJECTED"
    REVERSED = "REVERSED"


class City(StrEnum):
    CASABLANCA = "Casablanca"
    RABAT = "Rabat"
    MARRAKECH = "Marrakech"
    TANGER = "Tanger"
    FES = "Fes"
    MEKNES = "Meknes"
    AGADIR = "Agadir"
    OUJDA = "Oujda"
    KENITRA = "Kenitra"
    TETOUAN = "Tetouan"


class MerchantCategory(StrEnum):
    EPICERIE = "epicerie"
    CARBURANT = "carburant"
    TELECOM = "telecom"
    RESTAURATION = "restauration"
    PHARMACIE = "pharmacie"
    E_COMMERCE = "e-commerce"


WALLET_PREFIX = "W-"
MERCHANT_PREFIX = "M-"
DEVICE_PREFIX = "D-"

# Expected payee prefix for each transaction type.
PAYEE_PREFIX_BY_TYPE = {
    TransactionType.P2M: MERCHANT_PREFIX,
    TransactionType.P2P: WALLET_PREFIX,
}
