"""Status state machine tests."""

import itertools

import pytest

from app.domain import (
    ALLOWED_TRANSITIONS,
    TransactionStatus as S,
    is_allowed_transition,
)


EXPECTED_ALLOWED = {
    (S.INITIATED, S.AUTHORIZED),
    (S.INITIATED, S.REJECTED),
    (S.AUTHORIZED, S.COMPLETED),
    (S.AUTHORIZED, S.REJECTED),
    (S.COMPLETED, S.REVERSED),
}


def test_every_status_has_an_entry():
    assert set(ALLOWED_TRANSITIONS) == set(S)


@pytest.mark.parametrize(
    "current, target",
    list(itertools.product(S, S)),
)
def test_transition_table_is_exact(current, target):
    """All 25 pairs: only the five documented moves are allowed."""

    expected = (current, target) in EXPECTED_ALLOWED
    assert is_allowed_transition(current, target) is expected


@pytest.mark.parametrize("status", [S.REJECTED, S.REVERSED])
def test_final_statuses_have_no_exit(status):
    assert not ALLOWED_TRANSITIONS[status]


def test_accepts_plain_strings():
    assert is_allowed_transition("INITIATED", "AUTHORIZED")


def test_unknown_status_is_rejected():
    with pytest.raises(ValueError):
        is_allowed_transition("INITIATED", "CANCELLED")
