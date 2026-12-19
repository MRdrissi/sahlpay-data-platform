"""The versioned OpenAPI contract is valid and matches the code."""

import json

from openapi_spec_validator import validate

from app.export_openapi import CONTRACT_PATH, render_openapi


def test_contract_is_up_to_date():
    """Fails if the code changed without `python -m app.export_openapi`."""

    assert CONTRACT_PATH.read_text(encoding="utf-8") == render_openapi()


def test_contract_is_valid_openapi_3():
    contract = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))

    assert contract["openapi"].startswith("3.")
    validate(contract)


def test_routes_and_error_codes():
    paths = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))["paths"]

    expected = {
        ("/transactions", "post"): {"201", "400", "422"},
        ("/transactions/{tx_id}", "get"): {"200", "404", "422"},
        ("/transactions/{tx_id}/status", "post"): {"200", "404", "409", "422"},
        ("/merchants", "get"): {"200", "422"},
        ("/merchants", "post"): {"201", "409", "422"},
        ("/merchants/export", "get"): {"200"},
        ("/merchants/{merchant_id}", "get"): {"200", "404", "422"},
        ("/merchants/{merchant_id}", "put"): {"200", "404", "422"},
    }
    found = {
        (path, method): set(operation["responses"])
        for path, methods in paths.items()
        for method, operation in methods.items()
    }

    assert found == expected


def test_schemas_carry_examples():
    schemas = json.loads(
        CONTRACT_PATH.read_text(encoding="utf-8")
    )["components"]["schemas"]

    for name in (
        "Transaction", "TransactionCreate", "StatusChange",
        "Merchant", "MerchantUpdate", "ErrorResponse",
    ):
        assert schemas[name].get("examples"), name
