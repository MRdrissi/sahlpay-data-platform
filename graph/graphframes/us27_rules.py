"""ST-27-01: anomaly rules, default thresholds and ground truth for US-27.

The rules turn the US-24 graph measures into suspicions. A signal is a lead
for an analyst, never an automatic fraud decision.

Rules
-----
* shared_device: a device used by at least ``min_wallets_per_device`` distinct
  wallets (USES_DEVICE).
* collector: a wallet receiving TRANSFERS_TO from at least ``min_distinct_payers``
  distinct payers with an average received amount of at most
  ``max_avg_amount_mad`` (sum of total_mad / sum of tx_count).
* transfer_cycle: a directed cycle of ``cycle_length`` wallets (only 3 is
  supported, the US-24 triangle motif) whose every edge carries at least
  ``min_cycle_transfers`` transfers.

Default values and their justification are in ``JUSTIFICATIONS``. They were
measured on the US-23 reference graph (producer seed 42, 20 317 vertices,
37 950 edges) and on the US-23 fixture, which must be fully detected.
"""

from dataclasses import asdict, dataclass, fields, replace


SHARED_DEVICE = "shared_device"
TRANSFER_CYCLE = "transfer_cycle"
COLLECTOR = "collector"
ANOMALY_TYPES = (SHARED_DEVICE, TRANSFER_CYCLE, COLLECTOR)


@dataclass(frozen=True)
class AnomalyRules:
    min_wallets_per_device: int = 3
    min_distinct_payers: int = 3
    max_avg_amount_mad: float = 50.0
    cycle_length: int = 3
    min_cycle_transfers: int = 1

    def validate(self) -> "AnomalyRules":
        if self.min_wallets_per_device < 2:
            raise ValueError("A shared device needs at least 2 wallets")
        if self.min_distinct_payers < 2:
            raise ValueError("A collector needs at least 2 distinct payers")
        if not self.max_avg_amount_mad > 0:
            raise ValueError("max_avg_amount_mad must be positive")
        if self.cycle_length != 3:
            raise ValueError("Only directed triangles (cycle_length=3) are supported (US-24 motif)")
        if self.min_cycle_transfers < 1:
            raise ValueError("min_cycle_transfers must be at least 1")
        return self

    def with_overrides(self, **changes) -> "AnomalyRules":
        """Copy with some thresholds changed, validated (sensitivity analysis)."""
        unknown = set(changes) - {f.name for f in fields(self)}
        if unknown:
            raise ValueError(f"Unknown thresholds: {sorted(unknown)}")
        return replace(self, **changes).validate()

    def as_dict(self) -> dict:
        return asdict(self)


DEFAULT_RULES = AnomalyRules().validate()

JUSTIFICATIONS = {
    "min_wallets_per_device": (
        "Reference graph: each of the 9 969 ordinary devices is used by 1 wallet; "
        "D-FRAUD-SHARED-000 by 16 (3 in the fixture). 3 ignores a device shared by "
        "two people and keeps the fixture case."
    ),
    "min_distinct_payers": (
        "Ordinary wallets receive from at most 6 distinct payers; W-88999 from 40 "
        "(3 in the fixture). Alone, 3 would flag 774 wallets, so it is combined "
        "with max_avg_amount_mad."
    ),
    "max_avg_amount_mad": (
        "1 % of beneficiaries average under 99 MAD, the median is about 2 493 MAD; "
        "W-88999 averages 17.54 MAD (15 in the fixture). With >= 3 payers, "
        "50 MAD leaves only W-88999."
    ),
    "cycle_length": "US-24 finds directed triangles of distinct wallets.",
    "min_cycle_transfers": (
        "The injected cycle carries 80 transfers per edge (1 or 2 in the fixture); "
        "a natural triangle (W-13087, W-18138, W-16501) carries 1. 1 keeps the "
        "fixture detectable; the natural triangle is the expected false positive "
        "and disappears from 2 upward (sensitivity analysis)."
    ),
}

# Five values per threshold for ST-27-03, the default included.
SENSITIVITY_GRID = {
    "min_wallets_per_device": (2, 3, 5, 10, 20),
    "min_distinct_payers": (2, 3, 5, 10, 20),
    "max_avg_amount_mad": (30.0, 50.0, 100.0, 200.0, 500.0),
    "min_cycle_transfers": (1, 2, 5, 10, 50),
}


# ---------------------------------------------------------------- ground truth
# What producer/domain/fraud.py injects in slots 0-79 of every 5 000 events.
INJECTION_SLOTS = 80

GROUND_TRUTH = {
    SHARED_DEVICE: {
        "entity_id": "D-FRAUD-SHARED-000",
        "members": tuple(f"W-{n}" for n in range(88001, 88017)),
    },
    TRANSFER_CYCLE: {
        "entity_id": "W-88101",
        "members": ("W-88101", "W-88102", "W-88103"),
    },
    COLLECTOR: {
        "entity_id": "W-88999",
        "members": tuple(f"W-{n}" for n in range(88200, 88240)),
    },
}


def derive_ground_truth(fraud_overrides) -> dict:
    """Replay the producer's fraud_overrides(index, rng, merchant) on every slot.

    Returns the same structure as GROUND_TRUTH, so a test can prove that the
    constants above match the producer code.
    """
    import random

    merchant = {"merchant_id": "M-000", "city": "Rabat"}
    rng = random.Random(0)
    devices, transfers = {}, set()
    for slot in range(INJECTION_SLOTS):
        event = fraud_overrides(slot, rng, merchant)
        if not event:
            raise ValueError(f"Slot {slot} injects nothing")
        if event["type"] == "P2M":
            devices.setdefault(event["device_id"], set()).add(event["payer_wallet"])
        else:
            transfers.add((event["payer_wallet"], event["payee_id"]))
    # A transfer whose payee also pays belongs to the cycle; the others feed the collector.
    payers = {payer for payer, _ in transfers}
    cycle_edges = {edge for edge in transfers if edge[1] in payers}
    collectors = {}
    for payer, payee in transfers - cycle_edges:
        collectors.setdefault(payee, set()).add(payer)
    if fraud_overrides(INJECTION_SLOTS, rng, merchant):
        raise ValueError("Unexpected injection after slot 79")
    if len(devices) != 1 or len(collectors) != 1:
        raise ValueError("Expected one shared device and one collector")

    (device, wallets), = devices.items()
    (collector, payers), = collectors.items()
    cycle = sorted({wallet for edge in cycle_edges for wallet in edge})
    if len(cycle) != 3 or len(cycle_edges) != 3:
        raise ValueError("Expected one directed triangle")
    return {
        SHARED_DEVICE: {"entity_id": device, "members": tuple(sorted(wallets))},
        TRANSFER_CYCLE: {"entity_id": cycle[0], "members": tuple(cycle)},
        COLLECTOR: {"entity_id": collector, "members": tuple(sorted(payers))},
    }
