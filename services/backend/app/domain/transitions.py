"""Transaction status state machine."""

from collections.abc import Mapping

from .values import TransactionStatus as S


INITIAL_STATUS = S.INITIATED

ALLOWED_TRANSITIONS: Mapping[S, frozenset[S]] = {
    S.INITIATED: frozenset({S.AUTHORIZED, S.REJECTED}),
    S.AUTHORIZED: frozenset({S.COMPLETED, S.REJECTED}),
    S.COMPLETED: frozenset({S.REVERSED}),
    S.REJECTED: frozenset(),
    S.REVERSED: frozenset(),
}


def is_allowed_transition(current: S, target: S) -> bool:
    """Return True when a transaction may move from current to target."""

    return S(target) in ALLOWED_TRANSITIONS[S(current)]
