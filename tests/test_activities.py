"""The activities on their own: idempotency and failure, without a workflow.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from pathlib import Path

import pytest
from temporalio.testing import ActivityEnvironment

from tour import activities
from tour.shared import Order, next_order_id


def _order(order_id: str = "order-9001") -> Order:
    """Make a small order whose steps take one second, so the pretend bank keeps a record."""
    return Order(order_id, "test@example.com", 120.0, step_seconds=1.0)


def test_charging_twice_charges_once() -> None:
    env = ActivityEnvironment()
    env.run(activities.charge_card, _order())
    env.run(activities.charge_card, _order())  # what a retry after a crash does
    entry = activities.ledger_entry("order-9001")
    assert entry is not None and entry["charged"] == 120.0


def test_refunding_twice_refunds_once() -> None:
    env = ActivityEnvironment()
    env.run(activities.charge_card, _order())
    env.run(activities.refund_card, _order())
    env.run(activities.refund_card, _order())
    entry = activities.ledger_entry("order-9001")
    assert entry is not None and entry["refunded"] == 120.0


def test_a_refund_without_a_charge_gives_nothing_back() -> None:
    ActivityEnvironment().run(activities.refund_card, _order("order-9002"))  # a cancel came before the bank saw it
    assert activities.ledger_entry("order-9002") is None


def test_shipping_fails_while_the_carrier_is_down(state_dir: Path) -> None:
    (state_dir / "carrier-down").touch()
    with pytest.raises(activities.CarrierUnavailableError, match="503"):
        ActivityEnvironment().run(activities.ship_order, _order())


def test_order_ids_count_up() -> None:
    assert [next_order_id(), next_order_id()] == ["order-1001", "order-1002"]
