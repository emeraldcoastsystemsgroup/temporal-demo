"""The three programs of the Live code page in Java, against those in Python: the same run must go the same way.

Each test runs three times: the workflow and the steps in Java; the workflow in Java with the steps in Python; and the
workflow in Python with the steps in Java. The fourth pairing, all in Python, runs beside each as what to compare with.

Unlike ``tests/test_live.py``, the steps here are the real ones in both languages. What they act on is a pretend
cluster that speaks the part of Kubernetes' API the shop uses, over real HTTPS with a certificate of its own, and a
scripted model server. So the tests also hold the two languages to the same requests.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import re
import ssl
import threading
import uuid
import zlib
from collections.abc import AsyncIterator, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle, WorkflowHistory
from temporalio.exceptions import CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from agent import shared as agent_shared
from blocks import kubernetes
from blocks.where import QUERY, CodeLine
from live import shop, steps
from live.incident import IncidentWorkflow
from live.order import LiveOrderWorkflow
from live.release import ReleaseWorkflow
from live.shared import PROGRAMS, Release
from tour import activities as order_steps
from tour import shared as order_shared
from tour.shared import Order

from .languages import ROOT, asked, java_missing, java_worker, own_server, steps_on
from .model_server import ModelServer, refuse, say
from .test_cancel import Steps, cancel_asked, how_it_ended

TOKEN = "the-shop-account"
DEPLOYMENT = "/apis/apps/v1/namespaces/shop/deployments/checkout"
PODS = "/api/v1/namespaces/shop/pods"
ORDER = "/api/v1/namespaces/shop/services/checkout:80/proxy/checkout"
MADE = "2026-01-01T00:00:00Z"
MADE_AT = datetime.fromisoformat(MADE).timestamp()

REVIEW = {"risk": "high", "advice": 'The code reads settings["TAX_RATE"], which production does not have.'}
ROLL_BACK = {"cause": "1.5.0 reads a setting that is not there.", "quote": "KeyError: 'TAX_RATE'", "fix": "roll back"}
RESTART = {"cause": "The connections ran out.", "quote": "connection pool exhausted", "fix": "restart"}
CHOICES = ["roll back", "restart", "hand over"]

AGE = re.compile(r"\d+ (s|min|h|d) ago")
"""How long ago a release was, in what the model is shown. It depends on the moment of the request."""

NEW_RELEASE = re.compile(r'("at": )[0-9.e+]+(, "by": "the pipeline")')
"""The time of a release that a step has just made, in the note on the deployment."""


# ------------------------------------------------------------------------------------------------ the cluster


class PretendCluster:
    """A cluster with the shop's one deployment, which takes every change at once and says what its checkout does.

    The checkout fails while version 1.5 runs, as the real one does without its setting, and while it is jammed. New
    pods, which a release and a restart bring, start with an empty log and free connections.
    """

    def __init__(self, folder: Path) -> None:
        """Start serving on a free port, and leave the account's token and the certificate where ``bin/k3s`` does.

        Args:
            folder: Where the token and the certificate go.
        """
        folder.mkdir(parents=True, exist_ok=True)
        self.folder = folder
        self.requests: list[tuple[str, str, str]] = []
        """Every request: its method, its path and the kind of its body."""
        self.changes: list[dict[str, Any]] = []
        self.refused: list[str] = []
        """What was asked without the account's token."""
        self.runs("1.4.0")
        key = ec.generate_private_key(ec.SECP256R1())
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "pretend cluster")])
        certificate = (
            x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(name)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(datetime.now(UTC) - timedelta(days=1))
            .not_valid_after(datetime.now(UTC) + timedelta(days=1))
            .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), False)
            .add_extension(x509.BasicConstraints(ca=True, path_length=None), True)
            .sign(key, hashes.SHA256())
        )
        (folder / "ca.crt").write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
        private = key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
        )
        (folder / "tls.key").write_bytes(private)
        (folder / "token-shop").write_text(TOKEN, encoding="utf-8")
        outer = self

        class Handler(BaseHTTPRequestHandler):
            """Answers the requests the shop makes."""

            def log_message(self, *args: object) -> None:
                """Keep the test output quiet."""

            def answer(self) -> None:
                """Answer one request."""
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                kind = self.headers.get("Content-Type", "")
                if self.headers.get("Authorization") != f"Bearer {TOKEN}":
                    outer.refused.append(self.path)
                    status, said = 401, {"message": "Unauthorized"}
                else:
                    outer.requests.append((self.command, self.path, kind))
                    status, said = outer.handle(self.command, self.path, kind, body)
                text = said.encode() if isinstance(said, str) else json.dumps(said).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(text)))
                self.end_headers()
                self.wfile.write(text)

        for method in ("GET", "POST", "PATCH"):
            setattr(Handler, f"do_{method}", Handler.answer)

        self._http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        secure = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        secure.load_cert_chain(folder / "ca.crt", folder / "tls.key")
        self._http.socket = secure.wrap_socket(self._http.socket, server_side=True)
        threading.Thread(target=self._http.serve_forever, daemon=True).start()
        self.url = f"https://127.0.0.1:{self._http.server_port}"

    def runs(self, version: str, before: str = "", at: float = 0.0, jammed: bool = False) -> None:
        """Put the cluster into a state, and forget what was asked of it.

        Args:
            version: The version that runs.
            before: The version that ran before it. Empty: the running one was the first installation.
            at: When the running version was released, in Unix seconds, if there was one before it.
            jammed: Whether the checkout's connections are used up.
        """
        self.env = {"RELEASE": version, "CURRENCY": "USD"}
        self.notes: dict[str, str] = {}
        if before:
            noted = [Release(version, at, "a person, by hand"), Release(before, MADE_AT, "the pipeline")]
            self.notes[shop.RECORD] = json.dumps([vars(release) for release in noted])
        self.restarts: dict[str, str] = {}
        self.jammed = jammed
        self.log = [f"INFO checkout {version} started"]
        self.generation = 1
        self.requests.clear()
        self.changes.clear()
        self.refused.clear()

    @property
    def release(self) -> str:
        """The version that runs."""
        return self.env["RELEASE"]

    @property
    def noted(self) -> list[str]:
        """The versions that the note on the deployment lists, newest first."""
        return [one["version"] for one in json.loads(self.notes.get(shop.RECORD, "[]"))]

    def handle(self, method: str, path: str, kind: str, body: Any) -> tuple[int, Any]:
        """Do what one request asks for.

        Args:
            method: Its method.
            path: Its path, with its query.
            kind: The kind of its body.
            body: Its body.

        Returns:
            The status and the answer.
        """
        if path == DEPLOYMENT and method == "GET":
            return 200, self.deployment()
        if path == DEPLOYMENT and method == "PATCH":
            if kind != "application/strategic-merge-patch+json":
                return 415, {"message": f"the body is {kind}"}
            self.change(body)
            return 200, self.deployment()
        if path == PODS and method == "GET":
            return 200, {"items": [self.pod("checkout-old", MADE, leaving=True), self.pod("checkout-new", MADE)]}
        if path == f"{PODS}/checkout-new/log?tailLines=40&container=main" and method == "GET":
            return 200, "".join(f"{line}\n" for line in self.log[-40:])
        if path == ORDER and method == "POST":
            return self.order()
        return 404, {"message": f"nothing is at {method} {path}"}

    def deployment(self) -> dict[str, Any]:
        """Describe the deployment as Kubernetes does."""
        container = {"name": "main", "env": [{"name": name, "value": value} for name, value in self.env.items()]}
        template = {"metadata": {"annotations": dict(self.restarts)}, "spec": {"containers": [container]}}
        counts = {"replicas": 1, "updatedReplicas": 1, "availableReplicas": 1}
        return {
            "metadata": {"name": "checkout", "generation": self.generation, "creationTimestamp": MADE}
            | ({"annotations": dict(self.notes)} if self.notes else {}),
            "spec": {"replicas": 1, "template": template},
            "status": {"observedGeneration": self.generation, **counts},
        }

    def change(self, change: dict[str, Any]) -> None:
        """Take a change the way Kubernetes merges one: settings are matched by their names.

        Args:
            change: The fields to change.
        """
        self.changes.append(change)
        self.notes.update(change.get("metadata", {}).get("annotations", {}))
        template = change.get("spec", {}).get("template", {})
        restarts = template.get("metadata", {}).get("annotations", {})
        new_pods = any(self.restarts.get(name) != key for name, key in restarts.items())
        self.restarts.update(restarts)
        for container in template.get("spec", {}).get("containers", []):
            assert container["name"] == "main"
            for setting in container.get("env", []):
                new_pods = new_pods or self.env.get(setting["name"]) != setting["value"]
                self.env[setting["name"]] = setting["value"]
        if new_pods:
            self.generation += 1
            self.jammed = False
            self.log = [f"INFO checkout {self.release} started"]

    def pod(self, name: str, started: str, leaving: bool = False) -> dict[str, Any]:
        """Describe one pod of the checkout.

        Args:
            name: Its name.
            started: When it started.
            leaving: Whether it is on its way out.

        Returns:
            The pod, as Kubernetes describes it.
        """
        metadata: dict[str, Any] = {"name": name, "labels": {"app": "checkout", "kind": "service"}}
        if leaving:
            metadata["deletionTimestamp"] = started
        state = {"running": {"startedAt": started}}
        return {"metadata": metadata, "status": {"containerStatuses": [{"ready": True, "state": state}]}}

    def order(self) -> tuple[int, Any]:
        """Take one test order, and write a line about it when it fails."""
        if self.jammed:
            self.log.append("ERROR checkout failed: RuntimeError: connection pool exhausted, 10 of 10 in use")
        elif self.release.startswith("1.5."):
            self.log.append("ERROR checkout failed: KeyError: 'TAX_RATE'")
        else:
            return 200, {"total": 24.99, "currency": "USD"}
        return 500, {"error": "internal error"}

    def close(self) -> None:
        """Stop serving."""
        self._http.shutdown()
        self._http.server_close()


# ------------------------------------------------------------------------------------------------ the fixtures


@dataclass
class World:
    """Everything outside Temporal that the Java workers and the Python steps of this file share.

    Attributes:
        cluster: The pretend Kubernetes.
        model: The scripted model.
        folder: Where the files are.
    """

    cluster: PretendCluster
    model: ModelServer
    folder: Path

    @property
    def settings(self) -> dict[str, str]:
        """The variables of a Java worker's environment that point it at this world."""
        return {
            "K3S_ADDRESS": self.cluster.url,
            "K3S_STATE": str(self.cluster.folder),
            "ENV_FILE": str(self.folder / "settings.env"),
            "AGENT_STATE": str(self.folder / "agent"),
            "TOUR_STATE": str(self.folder / "bank"),
            "LIVE_LEAST_SECONDS": "0",
        }

    @property
    def model_down(self) -> Path:
        """The switch that turns the model off, for both languages."""
        return self.folder / "agent" / "model-down"

    def close(self) -> None:
        """Stop the cluster and the model."""
        self.cluster.close()
        self.model.close()


def make_world(folder: Path) -> World:
    """Start a pretend cluster and a scripted model, and write the settings that lead both languages to them.

    Args:
        folder: Where their files go.

    Returns:
        The world. Its ``close`` stops it.
    """
    made = World(PretendCluster(folder / "k3s"), ModelServer("scripted"), folder)
    (folder / "agent").mkdir()
    (folder / "bank").mkdir()
    (folder / "settings.env").write_text(f"VLLM_URL={made.model.url}\nVLLM_MODELS=scripted as Scripted\n")
    return made


def same_world(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the Python steps at the cluster, the model and the bank that the Java workers use.

    Args:
        world: The cluster, the model and the bank.
        monkeypatch: Puts the names back afterwards.
    """
    monkeypatch.setenv("ENV_FILE", str(world.folder / "settings.env"))
    monkeypatch.setattr(agent_shared, "MODEL_DOWN", world.model_down)
    monkeypatch.setattr(kubernetes, "ADDRESS", world.cluster.url)
    monkeypatch.setattr(kubernetes, "STATE", world.cluster.folder)
    monkeypatch.setattr(steps, "LEAST_SECONDS", 0.0)
    bank = world.folder / "bank"
    for module in (order_shared, order_steps):
        monkeypatch.setattr(module, "STATE_DIR", bank, raising=False)
        monkeypatch.setattr(module, "LEDGER", bank / "ledger.json", raising=False)
        monkeypatch.setattr(module, "CARRIER_DOWN", bank / "carrier-down", raising=False)


async def ended(env: WorkflowEnvironment, handle: WorkflowHandle[Any, Any], waits: float = 0.0) -> Any:
    """Wait for a run's result, while the test server skips the time the run spends waiting.

    Args:
        env: The test server, which skips time only when told.
        handle: The run.
        waits: How many seconds the run waits on its way for somebody who never answers.

    Returns:
        What the run returned.
    """
    result = asyncio.ensure_future(handle.result())
    if waits:
        await env.sleep(waits)
    return await result


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``), that skips time when told.

    Left to skip by itself while a result is awaited, the server's clock can end years further on than the run needed,
    and a Java worker takes no more steps once that clock is far enough ahead of its own. Here a test says how long
    its run waits (``ended``), and the clock moves that far and no further.
    """
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
def world(tmp_path_factory: pytest.TempPathFactory) -> Iterator[World]:
    """The pretend cluster, the scripted model and the bank that both languages use in this file."""
    made = make_world(tmp_path_factory.mktemp("live"))
    yield made
    made.close()


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, world: World) -> AsyncIterator[dict[str, str]]:
    """Run a Java worker for each program of the page; yields their task queues by the program's name."""
    if missing := java_missing():
        pytest.skip(missing)
    async with AsyncExitStack() as workers:
        yield {
            name: await workers.enter_async_context(
                java_worker(env, "live.Worker", "--program", name, "--slots", "8", **world.settings)
            )
            for name in PROGRAMS
        }


@pytest.fixture(autouse=True)
def one_world(state_dir: Path, world: World, monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Point the Python steps at the cluster, the model and the bank that the Java workers use."""
    same_world(world, monkeypatch)
    yield
    world.model_down.unlink(missing_ok=True)


@pytest.fixture
async def python_worker(env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run the three programs and all their steps in Python on one task queue; yields the queue's name."""
    queue = f"live-test-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(max_workers=8) as pool:
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[LiveOrderWorkflow, ReleaseWorkflow, IncidentWorkflow],
            activities=[*order_steps.ALL, *steps.ALL],
            activity_executor=pool,
            interceptors=[CodeLine()],
        ):
            yield queue


@dataclass(frozen=True)
class Desk:
    """Where runs are started in one pairing of languages.

    Attributes:
        client: The connection to the test's Temporal Service.
        workflows: The language that runs the workflow.
        steps: The language that runs the steps.
        java: The task queues of the Java workers, by the program's name.
        python: The task queue of the Python worker.
    """

    client: Client
    workflows: str
    steps: str
    java: dict[str, str] = field(repr=False)
    python: str = field(repr=False)

    def queue(self, program: str, language: str) -> str:
        """Name the task queue of one language's worker for a program.

        Args:
            program: ``order``, ``release`` or ``incident``.
            language: ``python`` or ``java``.

        Returns:
            The task queue.
        """
        return self.java[program] if language == "java" else self.python

    async def start(self, program: str, *given: Any, run: str = "") -> WorkflowHandle[Any, str]:
        """Start one of the page's programs.

        Args:
            program: ``order``, ``release`` or ``incident``.
            *given: What the workflow is given.
            run: The workflow id. Without it the run gets one of its own.

        Returns:
            The run's handle.
        """
        elsewhere = None if self.steps == self.workflows else self.queue(program, self.steps)
        return await self.client.start_workflow(
            PROGRAMS[program].workflow,
            args=given,
            id=run or f"live-{program}-{uuid.uuid4().hex[:8]}",
            task_queue=self.queue(program, self.workflows),
            memo=steps_on(elsewhere),
            result_type=str,
        )


PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the steps."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} steps")
def desk(request: pytest.FixtureRequest, env: WorkflowEnvironment, java: dict[str, str], python_worker: str) -> Desk:
    """One pairing of languages for a test."""
    workflows, with_steps = request.param
    return Desk(env.client, workflows, with_steps, java, python_worker)


@pytest.fixture
def python(env: WorkflowEnvironment, java: dict[str, str], python_worker: str) -> Desk:
    """The workflow and the steps in Python, to compare a pairing with."""
    return Desk(env.client, "python", "python", java, python_worker)


# ------------------------------------------------------------------------------------------------ helpers


async def question(handle: WorkflowHandle[Any, str]) -> dict[str, Any]:
    """Wait until a run asks a person something.

    Args:
        handle: The run.

    Returns:
        The question, its options and how long it waits.
    """
    for _ in range(600):
        if open_question := await handle.query("awaiting"):
            return dict(open_question)
        await asyncio.sleep(0.05)
    raise AssertionError("it never asked")


def went(history: WorkflowHistory) -> list[tuple[Any, ...]]:
    """List what a run asked for, as ``asked`` does, with the results of steps that ran side by side in one order.

    Args:
        history: A run's history.

    Returns:
        The entries of ``asked``. Results that follow each other directly are sorted: two steps that were asked for at
        the same moment finish in either order.
    """
    said: list[tuple[Any, ...]] = []
    together: list[tuple[Any, ...]] = []
    for entry in asked(history):
        if entry[0] == "result":
            together.append(entry)
            continue
        said += sorted(together, key=json.dumps)
        together = []
        said.append(entry)
    return said + sorted(together, key=json.dumps)


def failures(history: WorkflowHistory) -> list[tuple[str, str]]:
    """List the message and the type of every step's failure that a run's history holds.

    Args:
        history: A run's history.

    Returns:
        One entry for each step that failed for good.
    """
    found = []
    for event in history.events:
        if event.HasField("activity_task_failed_event_attributes"):
            failure = event.activity_task_failed_event_attributes.failure
            found.append((failure.message, failure.application_failure_info.type))
    return found


@dataclass
class Seen:
    """What one run did, to compare with what the same run did in another pairing.

    Attributes:
        went: What it asked Temporal for.
        cluster: The requests the cluster got.
        changes: The changes it made to the deployment, without the moments they were made at and the name of a
            restart, which is the run and the step that asked for it.
        model: What the model was sent, without how long ago things were.
        failed: The steps that failed for good.
    """

    went: list[tuple[Any, ...]]
    cluster: list[tuple[str, str, str]]
    changes: list[dict[str, Any]]
    model: str
    failed: list[tuple[str, str]]


async def seen(handle: WorkflowHandle[Any, str], world: World) -> Seen:
    """Collect what a run that has ended did.

    Args:
        handle: The run.
        world: The cluster and the model it used.

    Returns:
        What it asked for, and what the cluster and the model got.
    """
    history = await handle.fetch_history()
    changes: list[dict[str, Any]] = json.loads(json.dumps(world.cluster.changes))
    for change in changes:
        notes = change.get("metadata", {}).get("annotations", {})
        if shop.RECORD in notes:
            notes[shop.RECORD] = NEW_RELEASE.sub(r"\1(now)\2", notes[shop.RECORD])
        restarts = change.get("spec", {}).get("template", {}).get("metadata", {}).get("annotations", {})
        if "demo/restart" in restarts:
            restarts["demo/restart"] = "(this step)"
    model = AGE.sub("(some time) ago", json.dumps(world.model.requests, sort_keys=True))
    return Seen(went(history), sorted(world.cluster.requests), changes, model, failures(history))


def _tracking(order: Order) -> str:
    """Work out the tracking number the carrier gives an order."""
    return f"TRK-{zlib.crc32(order.order_id.encode()) % 1_000_000:06d}"


def _order(amount: float, step_seconds: float = 0.01) -> Order:
    """Make an order with short steps."""
    return Order(f"order-live-{uuid.uuid4().hex[:8]}", "test@example.com", amount, step_seconds)


# ------------------------------------------------------------------------------------------------ a release


async def test_a_release_that_breaks_production_is_taken_back_the_same_way(
    desk: Desk, python: Desk, world: World
) -> None:
    runs = []
    for side in (python, desk):
        world.cluster.runs("1.4.0")
        world.model.begin(say(json.dumps(REVIEW)))
        handle = await side.start("release", "1.5.0")
        asks = await question(handle)
        assert asks == {"question": "Release 1.5.0?", "options": ["release", "stop"], "timeout_seconds": 600.0}
        assert not world.cluster.changes, "nothing changes before a person said yes"
        assert await handle.execute_update("decide", "release", result_type=str) == "recorded: release"
        assert await handle.result() == "rolled back to 1.4.0"
        assert (world.cluster.release, world.cluster.noted) == ("1.4.0", ["1.4.0"])
        assert not world.cluster.refused, "every request carried the account's token"
        runs.append(await seen(handle, world))
    assert runs[1] == runs[0]
    labels = [entry[2] for entry in runs[1].went if entry[0] == "step"]
    assert labels == ["Run the tests", "Ask the model", "Deploy", "Check production", "Roll back"]
    assert ("result", [REVIEW]) in runs[1].went
    shown = json.loads(runs[1].model)[0]["messages"][1]["content"]
    assert shown.splitlines() == [
        "Version: 1.5.0",
        'New code: return round(sum(prices) * (1 + float(settings["TAX_RATE"])), 2)',
        "Settings in production: CURRENCY, RELEASE",
    ]
    # The deployment was changed twice, and what the roll back wrote is to the letter what Python writes.
    first_installation = f'[{{"version": "1.4.0", "at": {MADE_AT!r}, "by": "the first installation"}}]'
    assert runs[1].changes[1]["metadata"]["annotations"][shop.RECORD] == first_installation


async def test_a_release_that_works_is_kept(desk: Desk, python: Desk, world: World) -> None:
    runs = []
    for side in (python, desk):
        world.cluster.runs("1.4.0")
        world.model.begin(say(json.dumps({"risk": "low", "advice": "No setting is missing."})))
        handle = await side.start("release", "1.4.9")
        await question(handle)
        await handle.execute_update("decide", "release")
        assert await handle.result() == "released 1.4.9"
        assert (world.cluster.release, world.cluster.noted) == ("1.4.9", ["1.4.9", "1.4.0"])
        runs.append(await seen(handle, world))
    assert runs[1] == runs[0]
    assert "New code: return round(sum(prices), 2)" in json.loads(runs[1].model)[0]["messages"][1]["content"]


async def test_a_release_does_not_need_the_model_and_a_person_can_stop_it(
    desk: Desk, python: Desk, world: World
) -> None:
    runs = []
    for side in (python, desk):
        world.cluster.runs("1.4.0")
        world.model.begin(refuse(503), refuse(503), refuse(503))
        handle = await side.start("release", "1.5.0")
        await question(handle)
        await handle.execute_update("decide", "stop")
        assert await handle.result() == "stopped, nothing was changed"
        assert not world.cluster.changes and len(world.model.requests) == 3, "the model got its three tries"
        runs.append(await seen(handle, world))
    assert runs[1] == runs[0]
    ((message, kind),) = runs[1].failed
    assert kind == "HTTPStatusError" and message.startswith("Server error '503 Service Unavailable' for url")


async def test_a_failed_test_stops_the_release_before_anything_changes(desk: Desk, python: Desk, world: World) -> None:
    runs = []
    for side in (python, desk):
        world.cluster.runs("1.4.0")
        world.model.begin()
        handle = await side.start("release", "1.x")
        assert await handle.result() == "stopped, a test failed: invalid literal for int() with base 10: 'x'"
        assert not world.cluster.requests and not world.model.requests
        runs.append(await seen(handle, world))
    assert runs[1] == runs[0]
    assert [kind for _, kind in runs[1].failed] == ["TestFailed"]


async def test_the_tests_fail_once_and_for_good_without_the_setting(
    env: WorkflowEnvironment, java: dict[str, str], python: Desk, world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(steps, "TEST_SETTINGS", {"CURRENCY": "USD"})  # the tests forgot TAX_RATE, like production
    forgetful = {**world.settings, "LIVE_TEST_SETTINGS": "CURRENCY=USD"}
    async with java_worker(env, "live.Worker", "--program", "release", **forgetful) as queue:
        ours = await python.start("release", "1.5.0")
        theirs = await Desk(env.client, "java", "java", {"release": queue}, "").start("release", "1.5.0")
        assert await ours.result() == 'stopped, a test failed: {"error":"internal error"}'
        assert await theirs.result() == await ours.result()
        runs = [await seen(ours, world), await seen(theirs, world)]
    assert runs[1].went == runs[0].went and runs[1].failed == runs[0].failed
    assert [entry[1] for entry in runs[1].went if entry[0] == "step"] == ["run_tests"], "it was not tried again"


# ------------------------------------------------------------------------------------------------ an incident


async def test_an_incident_is_fixed_by_the_roll_back_a_person_chooses(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = (await env.get_current_time()).timestamp() - 100
    runs = []
    for side in (python, desk):
        world.cluster.runs("1.5.0", before="1.4.0", at=released)
        world.model.begin(say(json.dumps(ROLL_BACK)))
        handle = await side.start("incident")
        asks = await question(handle)
        assert asks == {"question": "The model says: roll back. Do it?", "options": CHOICES, "timeout_seconds": 600.0}
        assert not world.cluster.changes, "nothing changes before a person said yes"
        await handle.execute_update("decide", "roll back")
        assert await handle.result() == "fixed: roll back"
        assert (world.cluster.release, world.cluster.noted) == ("1.4.0", ["1.4.0"])
        runs.append(await seen(handle, world))
    assert runs[1] == runs[0]
    evidence = next(entry[3][0] for entry in runs[1].went if entry[:2] == ("step", "ask_model"))
    assert evidence["log"] == ["3 times: ERROR checkout failed: KeyError: 'TAX_RATE'", "INFO checkout 1.5.0 started"]
    assert [one["version"] for one in evidence["releases"]] == ["1.5.0", "1.4.0"] and evidence["tried"] == []
    assert ("result", ["rolled back to 1.4.0"]) in runs[1].went and ("result", [True]) in runs[1].went
    shown = json.loads(runs[1].model)[0]["messages"][1]["content"].splitlines()
    assert shown[0] == "Releases, newest first. The first one runs now:"
    assert (
        shown[1] == "1.5.0, (some time) ago, by a person, by hand" and shown[-1] == "Fixes that did not help: none yet"
    )


async def test_a_wrong_fix_is_noticed_and_the_model_is_told(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = (await env.get_current_time()).timestamp() - 100
    runs = []
    for side in (python, desk):
        world.cluster.runs("1.5.0", before="1.4.0", at=released)
        world.model.begin(say(json.dumps(ROLL_BACK)), say(json.dumps(ROLL_BACK)))
        handle = await side.start("incident")
        assert (await question(handle))["options"][0] == "roll back"
        await handle.execute_update("decide", "restart")  # the person does something else, and it does not help
        while len(world.model.requests) < 2:
            await asyncio.sleep(0.05)
        await question(handle)
        await handle.execute_update("decide", "roll back")
        assert await handle.result() == "fixed: roll back"
        runs.append(await seen(handle, world))
    assert runs[1] == runs[0]
    assert "Fixes that did not help: restart" in json.loads(runs[1].model)[1]["messages"][1]["content"]
    fixes = [entry[3] for entry in runs[1].went if entry[:2] == ("step", "apply_fix")]
    assert fixes == [["restart", "1.5.0"], ["roll back", "1.5.0"]]
    restart, roll_back = runs[1].changes
    assert restart == {"spec": {"template": {"metadata": {"annotations": {"demo/restart": "(this step)"}}}}}
    assert roll_back["spec"]["template"]["spec"]["containers"] == [
        {"name": "main", "env": [{"name": "RELEASE", "value": "1.4.0"}]}
    ]


async def test_a_jammed_checkout_is_restarted_on_the_models_advice(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    runs = []
    for side in (python, desk):
        world.cluster.runs("1.4.0", jammed=True)
        world.model.begin(say(json.dumps(RESTART)))
        handle = await side.start("incident")
        asks = await question(handle)
        assert (asks["question"], asks["options"]) == ("The model says: restart. Do it?", ["restart", "hand over"])
        await handle.execute_update("decide", "restart")
        assert await handle.result() == "fixed: restart"
        assert not world.cluster.jammed and world.cluster.release == "1.4.0"
        runs.append(await seen(handle, world))
    assert runs[1] == runs[0]
    assert ("result", ["restarted"]) in runs[1].went


async def test_advice_that_does_not_hold_is_the_last_choice(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = (await env.get_current_time()).timestamp() - 100
    invented = {**ROLL_BACK, "quote": "OutOfMemoryError"}
    runs = []
    for side in (python, desk):
        world.cluster.runs("1.5.0", before="1.4.0", at=released)
        world.model.begin(say(json.dumps(invented)))
        handle = await side.start("incident")
        asks = await question(handle)
        assert asks["question"] == "The model's advice does not hold. What should be done?"
        assert asks["options"] == ["restart", "hand over", "roll back"]
        await handle.execute_update("decide", "hand over")
        assert await handle.result() == "handed over to a person"
        runs.append(await seen(handle, world))
    assert runs[1] == runs[0]


async def test_an_incident_nobody_answers_is_handed_over_and_nothing_is_changed(
    env: WorkflowEnvironment, desk: Desk, python: Desk, world: World
) -> None:
    released = (await env.get_current_time()).timestamp() - 100
    world.model_down.touch()
    runs = []
    for side in (python, desk):
        world.cluster.runs("1.5.0", before="1.4.0", at=released)
        world.model.begin()
        handle = await side.start("incident")
        await question(handle)
        assert await ended(env, handle, waits=600) == "handed over to a person"
        assert not world.cluster.changes and not world.model.requests, "a model that is switched off is not asked"
        runs.append(await seen(handle, world))
    assert runs[1] == runs[0]
    assert runs[1].failed == [("the model is switched off", "ConnectionError")]
    timers = [entry for entry in runs[1].went if entry[0] == "timer"]
    assert timers == [("timer", "deadline for: No advice from the model. What should be done?", 600.0)]


# ------------------------------------------------------------------------------------------------ an order


async def test_a_small_live_order_asks_for_the_same_steps_as_in_python(desk: Desk, python: Desk) -> None:
    order = _order(120)
    ours = await python.start("order", order, run=order.order_id)
    assert await ours.result() == f"shipped, tracking {_tracking(order)}"
    theirs = await desk.start("order", order, run=order.order_id)  # the same order again, once the first has ended
    assert await theirs.result() == await ours.result()
    said = went(await theirs.fetch_history())
    assert said == went(await ours.fetch_history())
    assert [entry[2] for entry in said if entry[0] == "step"] == [
        "Charge card",
        "Reserve stock",
        "Ship",
        "Send receipt",
    ]
    assert next(entry[4] for entry in said if entry[0] == "step") == (14.0, 3.0)


async def test_a_large_live_order_asks_a_person_and_ships_on_a_yes(desk: Desk, python: Desk) -> None:
    order = _order(5000)
    handles = []
    for side in (python, desk):
        handle = await side.start("order", order, run=order.order_id)
        asks = await question(handle)
        assert asks == {"question": "Approve this order?", "options": ["approve", "reject"], "timeout_seconds": 120.0}
        await handle.execute_update("decide", "approve")
        assert await handle.result() == f"shipped, tracking {_tracking(order)}"
        handles.append(handle)
    assert went(await handles[1].fetch_history()) == went(await handles[0].fetch_history())


async def test_a_live_order_nobody_approves_gives_the_money_and_the_stock_back(
    env: WorkflowEnvironment, desk: Desk, python: Desk
) -> None:
    order = _order(5000, step_seconds=1.0)
    handles = []
    for side in (python, desk):
        handle = await side.start("order", order, run=order.order_id)
        await question(handle)
        assert await ended(env, handle, waits=120) == "cancelled, and the money went back"
        entry = order_steps.ledger_entry(order.order_id)
        assert entry is not None and (entry["charged"], entry["refunded"]) == (5000.0, 5000.0)
        handles.append(handle)
    said = went(await handles[1].fetch_history())
    assert said == went(await handles[0].fetch_history())
    assert [entry[2] for entry in said if entry[0] == "step"][2:] == ["Release stock", "Refund card"]
    assert [entry for entry in said if entry[0] == "timer"] == [("timer", "deadline for: Approve this order?", 120.0)]


async def test_a_cancelled_live_order_gives_the_money_and_the_stock_back(desk: Desk) -> None:
    order = _order(5000, step_seconds=1.0)
    handle = await desk.start("order", order, run=order.order_id)
    await question(handle)
    await handle.cancel()
    with pytest.raises(WorkflowFailureError) as ended:
        await handle.result()
    assert isinstance(ended.value.cause, CancelledError)
    assert await how_it_ended(handle) == "CANCELED"
    entry = order_steps.ledger_entry(order.order_id)
    assert entry is not None and (entry["charged"], entry["refunded"]) == (5000.0, 5000.0)
    names = [entry[1] for entry in went(await handle.fetch_history()) if entry[0] == "step"]
    assert names == ["charge_card", "reserve_stock", "release_stock", "refund_card"]


async def cancel_during(client: Client, java: str, held: Steps) -> WorkflowHandle[Any, str]:
    """Start a small live order in Java, cancel it in the middle of the held step, and wait until it has closed.

    Args:
        client: The connection to the test's Temporal Service.
        java: The task queue of the Java worker, which runs the workflow.
        held: The scripted steps, which a Python worker runs.

    Returns:
        The closed order.
    """
    order = Order(f"order-cancel-{uuid.uuid4().hex[:8]}", "test@example.com", 50.0, step_seconds=1.0)
    async with Worker(client, task_queue=order.order_id, activities=held.all()):
        handle = await client.start_workflow(
            "LiveOrderWorkflow",
            order,
            id=order.order_id,
            task_queue=java,
            memo=steps_on(order.order_id),
            result_type=str,
        )
        await asyncio.wait_for(held.begun.wait(), 20)
        await handle.cancel()
        if not held.hears_the_cancel:
            while not await cancel_asked(handle):
                await asyncio.sleep(0.05)
            held.go_on.set()
        try:
            await handle.result()
        except WorkflowFailureError as error:
            assert isinstance(error.cause, CancelledError)
    return handle


@pytest.mark.parametrize("held", ["charge_card", "reserve_stock", "ship_order"])
async def test_in_java_a_step_of_a_live_order_that_a_cancel_stops_is_taken_back(
    env: WorkflowEnvironment, java: dict[str, str], held: str
) -> None:
    scripted = Steps(held, hears_the_cancel=True)
    assert await how_it_ended(await cancel_during(env.client, java["order"], scripted)) == "CANCELED"
    assert scripted.done[-2:] == ["release_stock", "refund_card"]
    assert held not in scripted.done and "send_receipt" not in scripted.done


async def test_in_java_a_cancel_reaches_a_live_order_once_as_it_does_in_python(
    env: WorkflowEnvironment, java: dict[str, str]
) -> None:
    scripted = Steps("charge_card", hears_the_cancel=False)
    assert await how_it_ended(await cancel_during(env.client, java["order"], scripted)) == "CANCELED"
    # The charge finished although a cancel was asked for. Python then reserves the stock as usual, and so does Java.
    assert scripted.done == ["charge_card", "reserve_stock", "release_stock", "refund_card"]
    scripted = Steps("reserve_stock", hears_the_cancel=False)
    assert await how_it_ended(await cancel_during(env.client, java["order"], scripted)) == "CANCELED"
    assert scripted.done == ["charge_card", "reserve_stock", "release_stock", "refund_card"]


async def test_in_java_a_cancel_that_comes_too_late_to_stop_the_parcel_takes_nothing_back_and_sends_the_receipt(
    env: WorkflowEnvironment, java: dict[str, str]
) -> None:
    scripted = Steps("ship_order", hears_the_cancel=False)
    handle = await cancel_during(env.client, java["order"], scripted)
    assert scripted.done == ["charge_card", "reserve_stock", "ship_order", "send_receipt"]
    # The one place where the two cannot be the same: the Python order ends as completed, with its result. Java's SDK
    # ends every workflow that was asked to cancel as cancelled, whatever its code returns (docs/LANGUAGES.md).
    assert await how_it_ended(handle) == "CANCELED"


async def test_in_java_a_cancel_during_the_receipt_does_not_refund_a_shipped_live_order(
    env: WorkflowEnvironment, java: dict[str, str]
) -> None:
    scripted = Steps("send_receipt", hears_the_cancel=True)
    assert await how_it_ended(await cancel_during(env.client, java["order"], scripted)) == "CANCELED"
    assert scripted.done == ["charge_card", "reserve_stock", "ship_order"]


# ------------------------------------------------------------------------------------------------ the line


def _line(program: str, number: int) -> str:
    """Read one line of a program's Java file."""
    file = ROOT / "java" / "live" / f"{PROGRAMS[program].workflow}Impl.java"
    return file.read_text(encoding="utf-8").splitlines()[number - 1].strip()


async def test_a_waiting_run_in_java_says_which_line_of_its_own_file_it_stands_on(
    env: WorkflowEnvironment, java: dict[str, str], python: Desk, world: World
) -> None:
    released = (await env.get_current_time()).timestamp() - 100
    world.cluster.runs("1.5.0", before="1.4.0", at=released)
    world.model.begin(say(json.dumps(ROLL_BACK)), say(json.dumps(REVIEW)))
    there = Desk(env.client, "java", "java", java, "")
    incident = await there.start("incident")
    await question(incident)
    assert _line("incident", await incident.query(QUERY)).startswith("String fix = human.ask(")
    await incident.execute_update("decide", "hand over")
    assert await incident.result() == "handed over to a person"
    assert await incident.query(QUERY) is None, "a run that has ended stands nowhere"

    release = await there.start("release", "1.4.9")
    await question(release)
    assert _line("release", await release.query(QUERY)).startswith("String answer = human.ask(")
    await release.execute_update("decide", "stop")
    await release.result()

    # While a step runs, the line is the one that asked for it, although a helper further down does the waiting.
    scripted = Steps("ship_order", hears_the_cancel=True)
    order = Order(f"order-line-{uuid.uuid4().hex[:8]}", "test@example.com", 50.0, step_seconds=1.0)
    async with Worker(env.client, task_queue=order.order_id, activities=scripted.all()):
        handle = await env.client.start_workflow(
            "LiveOrderWorkflow",
            order,
            id=order.order_id,
            task_queue=java["order"],
            memo=steps_on(order.order_id),
            result_type=str,
        )
        await asyncio.wait_for(scripted.begun.wait(), 20)
        assert _line("order", await handle.query(QUERY)) == 'tracking = go(() -> step("Ship").shipOrder(order));'
        scripted.go_on.set()
        assert await handle.result() == "shipped, tracking result of ship_order"
