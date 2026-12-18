"""The contract between the languages: what the Java offers Temporal is what the Python offers.

``tools/languages.py`` lists both and compares them. These tests hold the Java of this checkout to the contract, keep
the table in ``docs/LANGUAGES.md`` current, and show that the comparison notices each kind of difference.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import copy

import pytest

from tools import languages

from .languages import java_missing

needs_java = pytest.mark.skipif(bool(java_missing()), reason=java_missing())


@needs_java
def test_the_java_offers_temporal_what_the_python_offers() -> None:
    python, java = languages.python_listing(), languages.java_listing()
    assert languages.differences(python, java) == []
    assert "tour" in java and java["tour"]["workflows"], "the orders are in Java, so the comparison had work to do"


@needs_java
def test_the_table_in_the_document_is_the_one_the_code_gives() -> None:
    made = languages.table(languages.python_listing(), languages.java_listing())
    assert languages.written_table() == made, "python -m tools.languages --write"


def test_each_kind_of_difference_is_noticed() -> None:
    python = {"tour": languages.python_listing()["tour"]}
    same = copy.deepcopy(python)
    assert languages.differences(python, same) == []

    java = copy.deepcopy(python)
    del java["tour"]["steps"]["refund_card"]
    java["tour"]["steps"]["send_receipt"] = 1
    java["tour"]["steps"]["charge_twice"] = 1
    java["tour"]["workflows"]["OrderWorkflow"]["signals"] = ["approve"]
    java["tour"]["values"]["Order"] = ["amount", "customer", "order_id"]
    java["tours"] = copy.deepcopy(python["tour"])
    assert languages.differences(python, java) == [
        "tour: OrderWorkflow has signals ['approve', 'reject'] in Python and ['approve'] in Java",
        "tour: the step refund_card is not in Java",
        "tour: the step send_receipt takes 2 arguments in Python and 1 in Java",
        "tour: charge_twice is in Java and not in Python",
        "tour: Order has the fields ['amount', 'approval_timeout_seconds', 'customer', 'order_id', 'step_seconds'] "
        "in Python and ['amount', 'customer', 'order_id'] in Java",
        "tours: java/tours has no python/tours beside it",
    ]


def test_what_stays_in_python_on_purpose_is_not_a_difference() -> None:
    python = {"training": languages.python_listing()["training"]}
    java = copy.deepcopy(python)
    java["training"]["steps"] = {}
    assert "training" in languages.PYTHON_ONLY
    assert languages.differences(python, java) == []
