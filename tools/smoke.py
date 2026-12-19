"""Exercise real demo scenarios through the local dashboard and fail when any run fails.

    python -m tools.smoke                       the core demonstrations, on Python's workers
    python -m tools.smoke --language java       the same, on the workers of another language

The language goes along in the header ``X-Language``, as a page sends it. A part of the demo that is not written in
that language runs in Python, and each result says which language carried out which part.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx

CORE = [
    "happy",
    "crash",
    "outage",
    "approval",
    "purchase",
    "pipeline",
    "deploy",
    "check",
    "encryption",
    "schedule",
    "batch",
]
PARAMETERS: dict[str, dict[str, Any]] = {"approval": {"timeout": 5}, "batch": {"count": 30}}
PAGES = ["/", "/demonstrations", "/business", "/chat", "/performance", "/watch"]

LANGUAGE_HEADER = "X-Language"
"""The header in which a page, and this tool, names the language whose workers carry out a run."""


async def request(client: httpx.AsyncClient, method: str, path: str, **options: Any) -> Any:
    """Read one JSON response and reject HTTP failures.

    Args:
        client: The dashboard connection.
        method: The HTTP method.
        path: A relative API path.
        **options: Request options, such as a JSON body.

    Returns:
        The decoded response.
    """
    response = await client.request(method, path, **options)
    response.raise_for_status()
    return response.json()


async def drive(client: httpx.AsyncClient, run: dict[str, Any], sent: set[str]) -> None:
    """Press the safe recovery buttons needed by unattended smoke scenarios.

    Args:
        client: The dashboard connection.
        run: The scenario's current narration and buttons.
        sent: Actions already taken in this scenario.
    """
    offered = {action["id"] for action in run.get("actions", [])}
    plan = ["trigger", "pause", "resume", "backfill", "finish"] if run["scenario"] == "schedule" else ["fix-carrier"]
    for action in plan:
        if action in offered and action not in sent:
            if action == "fix-carrier" and time.time() - run["started"] < 5:
                return
            await request(client, "POST", f"/api/runs/{run['id']}/actions/{action}")
            sent.add(action)
            await asyncio.sleep(2)
            return


def verdict(run: dict[str, Any]) -> None:
    """Reject a failed scenario and workflows whose final state does not match the question.

    Args:
        run: A completed scenario response.

    Raises:
        AssertionError: The demonstration failed or its known result is wrong.
    """
    errors = [line["text"] for line in run["lines"] if line["kind"] == "error"]
    if run["state"] != "done":
        raise AssertionError("; ".join(errors) or f"scenario ended in {run['state']}")
    if run["scenario"] == "check":
        outcomes = list(run["result"].values())
        if outcomes.count("safe") != 2 or outcomes.count("would break it") != 1:
            raise AssertionError(f"Replay did not detect the breaking edit: {outcomes}")


async def scenario(client: httpx.AsyncClient, key: str, timeout: float) -> dict[str, Any]:
    """Run one scenario, following its progress until it succeeds or fails.

    Args:
        client: The dashboard connection.
        key: The scenario's catalogue key.
        timeout: The maximum wall time for this scenario.

    Returns:
        The scenario's result for the validation report.
    """
    started = time.monotonic()
    run = await request(client, "POST", f"/api/scenarios/{key}", json=PARAMETERS.get(key, {}))
    sent: set[str] = set()
    async with asyncio.timeout(timeout):
        while run["state"] == "running":
            await drive(client, run, sent)
            await asyncio.sleep(0.5)
            run = await request(client, "GET", f"/api/runs/{run['id']}")
    verdict(run)
    return {
        "scenario": key,
        "passed": True,
        "seconds": round(time.monotonic() - started, 1),
        "run": run["id"],
        "parts": run.get("parts", {}),
    }


async def language_ready(client: httpx.AsyncClient, key: str) -> None:
    """Make sure the dashboard has the language and that it can run on this computer.

    Args:
        client: The dashboard connection.
        key: The language's key, such as ``java``.

    Raises:
        AssertionError: The dashboard does not know the language, or says what it needs first.
    """
    known = {language["key"]: language for language in await request(client, "GET", "/api/languages")}
    if key not in known:
        raise AssertionError(f"there is no language {key!r}: the dashboard has {', '.join(known)}")
    if not known[key]["available"]:
        raise AssertionError(f"{known[key]['title']} cannot run here: {known[key]['missing']}")


async def validate(options: argparse.Namespace) -> int:
    """Verify the pages and selected scenarios, writing a local JSON evidence file.

    Args:
        options: The parsed smoke-test arguments.

    Returns:
        Zero when every check passed, otherwise one.
    """
    results: list[dict[str, Any]] = []
    chosen = {LANGUAGE_HEADER: options.language}
    async with httpx.AsyncClient(base_url=options.url, timeout=30, headers=chosen) as client:
        for path in PAGES:
            (await client.get(path)).raise_for_status()
        try:
            await language_ready(client, options.language)
        except AssertionError as error:
            print(f"Smoke test failed: {error}.", file=sys.stderr)
            return 1
        for key in options.scenarios or [*CORE, *(["everything"] if options.business else [])]:
            try:
                result = await scenario(client, key, options.timeout)
            except (httpx.HTTPError, TimeoutError, AssertionError) as error:
                result = {"scenario": key, "passed": False, "error": str(error) or type(error).__name__}
            results.append(result)
            print(json.dumps(result), flush=True)
            if not result["passed"]:
                break
    report = Path(options.report)
    report.parent.mkdir(parents=True, exist_ok=True)
    said = {"url": options.url, "language": options.language, "results": results}
    report.write_text(json.dumps(said, indent=2) + "\n")
    return int(any(not row["passed"] for row in results))


def main() -> int:
    """Parse smoke-test options and run the live validation.

    Returns:
        The validation exit code.
    """
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("scenarios", nargs="*", help="catalogue keys; default: the core demonstrations")
    parser.add_argument("--business", action="store_true", help="also run all 16 Kubernetes business failure tests")
    parser.add_argument("--url", default="http://127.0.0.1:8400")
    parser.add_argument("--language", default="python", help="the language whose workers carry out the runs: java")
    parser.add_argument("--timeout", type=float, default=420, help="seconds per scenario")
    parser.add_argument("--report", default="demo/state/validation.json")
    options = parser.parse_args()
    if urlparse(options.url).hostname not in {"127.0.0.1", "localhost", "::1"}:
        parser.error("Live smoke tests require a local dashboard.")
    try:
        return asyncio.run(validate(options))
    except (httpx.HTTPError, OSError) as error:
        print(f"Smoke test failed: {error}. Start the dashboard with ./bin/demo.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
