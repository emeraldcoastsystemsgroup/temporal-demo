"""Check that the live validation command reports failed demonstrations and unsafe replay outcomes.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from tools import smoke
from tools.smoke import verdict

CLIENT = httpx.AsyncClient
"""The real client, which a test replaces with one that talks to pretended pages."""

LANGUAGES = [
    {"key": "python", "title": "Python", "available": True, "missing": ""},
    {"key": "java", "title": "Java", "available": True, "missing": ""},
]


class Dashboard:
    """Pages that start nothing: they keep each request, under its address's language, and end a run when asked."""

    def __init__(self, languages: list[dict[str, Any]]) -> None:
        """Keep the list of languages the pages will give.

        Args:
            languages: The list.
        """
        self.languages = languages
        self.asked: list[tuple[str, str, str | None]] = []

    def answer(self, request: httpx.Request) -> httpx.Response:
        """Answer one request as the pages would.

        Args:
            request: The request.

        Returns:
            A page, the languages, or a run.
        """
        _, language, rest = request.url.path.split("/", 2)  # /java/api/languages: the language, then the address
        path = f"/{rest}"
        self.asked.append((request.method, path, language))
        if path == "/api/languages":
            return httpx.Response(200, json=self.languages)
        if path.startswith("/api/scenarios/"):
            return httpx.Response(200, json={"id": "r1", "state": "running", "scenario": "happy", "lines": []})
        if path.startswith("/api/runs/"):
            done = {"id": "r1", "state": "done", "scenario": "happy", "lines": [], "parts": {"tour": "java"}}
            return httpx.Response(200, json=done)
        return httpx.Response(200, text="<html></html>")


def smoke_through(dashboard: Dashboard, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, language: str) -> int:
    """Run the smoke test against pretended pages.

    Args:
        dashboard: The pages.
        monkeypatch: Puts back what is changed here.
        tmp_path: Where the report goes.
        language: The language to ask for.

    Returns:
        The smoke test's exit status.
    """

    def client(**options: Any) -> httpx.AsyncClient:
        """Make the smoke test's client talk to the pretended pages."""
        return CLIENT(**options, transport=httpx.MockTransport(dashboard.answer))

    monkeypatch.setattr(smoke.httpx, "AsyncClient", client)
    options = argparse.Namespace(
        url="http://127.0.0.1:8400",
        language=language,
        scenarios=["happy"],
        business=False,
        timeout=5,
        report=str(tmp_path / "validation.json"),
    )
    return asyncio.run(smoke.validate(options))


def test_the_smoke_test_names_its_language_on_every_request_and_reports_who_did_what(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    dashboard = Dashboard(LANGUAGES)
    assert smoke_through(dashboard, monkeypatch, tmp_path, "java") == 0
    assert {language for _, _, language in dashboard.asked} == {"java"}
    assert ("POST", "/api/scenarios/happy", "java") in dashboard.asked
    report = json.loads((tmp_path / "validation.json").read_text())
    assert report["language"] == "java"
    assert report["results"][0]["passed"] and report["results"][0]["parts"] == {"tour": "java"}


def test_the_smoke_test_asks_for_python_unless_told_otherwise(monkeypatch: pytest.MonkeyPatch):
    asked: list[str] = []

    async def validate(options: argparse.Namespace) -> int:
        """Keep the language the command line came down to."""
        asked.append(options.language)
        return 0

    monkeypatch.setattr(smoke, "validate", validate)
    monkeypatch.setattr("sys.argv", ["smoke", "happy"])
    assert smoke.main() == 0
    monkeypatch.setattr("sys.argv", ["smoke", "happy", "--language", "java"])
    assert smoke.main() == 0
    assert asked == ["python", "java"]


def test_the_smoke_test_stops_before_any_run_when_the_language_cannot_run_here(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    missing = "the Java programs are not built: run ./bin/java build"
    dashboard = Dashboard([LANGUAGES[0], {**LANGUAGES[1], "available": False, "missing": missing}])
    assert smoke_through(dashboard, monkeypatch, tmp_path, "java") == 1
    assert f"Java cannot run here: {missing}" in capsys.readouterr().err
    assert smoke_through(dashboard, monkeypatch, tmp_path, "cobol") == 1
    assert "there is no language 'cobol': the dashboard has python, java" in capsys.readouterr().err
    assert not any(path.startswith("/api/scenarios/") for _, path, _ in dashboard.asked)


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
