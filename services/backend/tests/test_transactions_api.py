"""Transactions endpoints (TestClient, SQLite, recording publisher)."""

import itertools

import pytest

from app.domain import TransactionStatus as S, is_allowed_transition
from app.events import to_event
from app.services.transactions import utc_now


NEW_P2M = {
    "type": "P2M",
    "payer_wallet": "W-10001",
    "payee_id": "M-001",
    "device_id": "D-10001",
    "city": "Rabat",
    "channel": "APP",
    "amount_mad": 125.5,
}

# Shortest path of allowed transitions from INITIATED to each status.
PATH_TO = {
    S.INITIATED: [],
    S.AUTHORIZED: [S.AUTHORIZED],
    S.COMPLETED: [S.AUTHORIZED, S.COMPLETED],
    S.REJECTED: [S.REJECTED],
    S.REVERSED: [S.AUTHORIZED, S.COMPLETED, S.REVERSED],
}


def create(client, **changes):
    response = client.post("/transactions", json={**NEW_P2M, **changes})
    assert response.status_code == 201, response.text
    return response.json()


def move(client, tx_id, status):
    return client.post(f"/transactions/{tx_id}/status", json={"status": status})


def test_create_returns_initiated_transaction(client, publisher):
    body = create(client)

    assert body["tx_id"].startswith("TX-") and len(body["tx_id"]) == 35
    assert body["status"] == "INITIATED"
    assert body["amount_mad"] == 125.5
    assert body["event_time"].endswith("Z")
    assert {k: body[k] for k in NEW_P2M} == NEW_P2M
    # One event, identical to the response body.
    assert [to_event(tx) for tx in publisher.published] == [body]


def test_get_returns_current_state(client):
    created = create(client)
    move(client, created["tx_id"], "AUTHORIZED")

    response = client.get(f"/transactions/{created['tx_id']}")

    assert response.status_code == 200
    assert response.json()["status"] == "AUTHORIZED"


def test_unknown_transaction_is_404(client):
    for response in (
        client.get("/transactions/TX-UNKNOWN"),
        move(client, "TX-UNKNOWN", "AUTHORIZED"),
    ):
        assert response.status_code == 404
        assert response.json() == {"detail": "Transaction TX-UNKNOWN not found"}


@pytest.mark.parametrize(
    "changes",
    [{"type": "P2M", "payee_id": "W-10002"}, {"type": "P2P", "payee_id": "M-001"}],
)
def test_payee_rule_is_400_and_nothing_is_published(client, publisher, changes):
    response = client.post("/transactions", json={**NEW_P2M, **changes})

    assert response.status_code == 400
    assert "payee_id must start with" in response.json()["detail"]
    assert publisher.published == []


@pytest.mark.parametrize(
    "changes",
    [{"city": "Paris"}, {"amount_mad": -1}, {"amount_mad": 1.234},
     {"channel": "MOBILE"}, {"status": "COMPLETED"}, {"payer_wallet": "X-1"}],
)
def test_invalid_body_is_422(client, changes):
    response = client.post("/transactions", json={**NEW_P2M, **changes})

    assert response.status_code == 422


@pytest.mark.parametrize(
    "current, target",
    list(itertools.product(S, S)),
)
def test_every_transition_through_the_api(client, publisher, current, target):
    """All 25 pairs: 200 + one event if allowed, 409 + no event otherwise."""

    tx_id = create(client)["tx_id"]
    for step in PATH_TO[current]:
        assert move(client, tx_id, step).status_code == 200
    published_before = len(publisher.published)

    response = move(client, tx_id, target)

    if is_allowed_transition(current, target):
        assert response.status_code == 200
        assert response.json()["status"] == target
        assert len(publisher.published) == published_before + 1
        assert publisher.published[-1].status == target
    else:
        assert response.status_code == 409
        assert response.json() == {
            "detail": f"Transition {current} -> {target} is not allowed"
        }
        assert len(publisher.published) == published_before
        assert client.get(f"/transactions/{tx_id}").json()["status"] == current


def test_full_lifecycle_publishes_one_event_per_status(client, publisher):
    tx_id = create(client, type="P2P", payee_id="W-10002")["tx_id"]
    for status in ("AUTHORIZED", "COMPLETED", "REVERSED"):
        move(client, tx_id, status)

    assert [(t.tx_id, t.status) for t in publisher.published] == [
        (tx_id, "INITIATED"), (tx_id, "AUTHORIZED"),
        (tx_id, "COMPLETED"), (tx_id, "REVERSED"),
    ]
    times = [t.event_time for t in publisher.published]
    assert times == sorted(times) and times[-1] <= utc_now()


def test_health(client, publisher):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {
        "status": "ok", "database": "ok", "kafka": "ok",
        "topic": "transactions",
    }

    publisher.available = False
    response = client.get("/health")
    assert response.status_code == 503
    assert response.json()["kafka"] == "unavailable"
