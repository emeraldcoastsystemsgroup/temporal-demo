"""Check that the live validation command reports failed demonstrations and unsafe replay outcomes.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import pytest

from tools.smoke import verdict


def test_a_failed_demonstration_cannot_pass():
    with pytest.raises(AssertionError, match="worker disappeared"):
        verdict({"state": "failed", "lines": [{"kind": "error", "text": "worker disappeared"}]})


def test_replay_must_reject_the_incompatible_change():
    with pytest.raises(AssertionError, match="Replay did not detect"):
        verdict({"state": "done", "scenario": "check", "lines": [], "result": {"v1": "safe", "v2": "safe"}})


def test_expected_replay_failure_is_part_of_a_passing_demonstration():
    verdict(
        {
            "state": "done",
            "scenario": "check",
            "lines": [],
            "result": {"unchanged": "safe", "edited": "would break it", "patched": "safe"},
        }
    )
