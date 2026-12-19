"""Shared test fixtures.

The tests never touch the cluster in ``cluster/``: they run against the SDK's own test server, which starts
in about a second and can skip time, so a two-minute approval timeout passes instantly. The pretend outside
systems' files are redirected to a temporary folder for every test. The agent's tests run its real workflows, activities
and sandbox, with two scripted model servers.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from temporalio.client import Client
from temporalio.service import RPCError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from agent import activities as agent_activities
from agent import rerun
from agent import shared as agent_shared
from agent.compare import CompareWorkflow
from agent.tune import CheckModelsWorkflow
from agent.workflows import ConversationWorkflow, PostWorkflow
from batch import activities as batch_activities
from batch import shared as batch_shared
from batch.workflows import BatchWorkflow, StatementWorkflow
from connect import call as connect_call
from connect import products as connect_products
from pipeline import activities as pipeline_activities
from pipeline import processes
from pipeline.workflow import FiveStepProcess
from purchase import activities as purchase_activities
from purchase import shared as purchase_shared
from purchase.workflows import PurchaseWorkflow
from tour import activities, shared
from tour.workflows import OrderWorkflow

from .chats import Chat, Models
from .ticket_server import TicketServer


@pytest.fixture(scope="session")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """One time-skipping test server for the whole test session."""
    async with await WorkflowEnvironment.start_time_skipping() as environment:
        yield environment


@pytest.fixture
async def quiet_server() -> AsyncIterator[WorkflowEnvironment]:
    """A test server of its own: a run that no worker takes up keeps a server from skipping time."""
    async with await WorkflowEnvironment.start_time_skipping() as environment:
        yield environment


SETTINGS = """VLLM_URL=http://127.0.0.1:9/v1
VLLM_MODELS=big as Big
OLLAMA_URL=http://127.0.0.1:9/v1
OLLAMA_MODELS=small as Small
"""
"""The settings of a test that does not need a model: two of them, and nobody answers for either."""


@pytest.fixture(autouse=True)
def state_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """Point the settings, the switches, the ledger and the order counter at a fresh temporary folder."""
    (tmp_path / "settings.env").write_text(SETTINGS)
    monkeypatch.setenv("ENV_FILE", str(tmp_path / "settings.env"))
    monkeypatch.setattr(agent_shared, "MODEL_DOWN", tmp_path / "model-down")
    for module in (shared, activities):
        monkeypatch.setattr(module, "STATE_DIR", tmp_path, raising=False)
        monkeypatch.setattr(module, "LEDGER", tmp_path / "ledger.json", raising=False)
        monkeypatch.setattr(module, "CARRIER_DOWN", tmp_path / "carrier-down", raising=False)
    monkeypatch.setattr(shared, "ORDER_COUNTER", tmp_path / "next-order")
    monkeypatch.setattr(agent_shared, "STATE_DIR", tmp_path / "agent")
    monkeypatch.setattr(agent_shared, "WORKSPACES", tmp_path / "agent" / "work")
    monkeypatch.setattr(purchase_shared, "SUPPLIER", tmp_path / "supplier.json")
    monkeypatch.setattr(processes, "CALL_SECONDS", 0.0)
    monkeypatch.setattr(batch_shared, "MAILBOX", tmp_path / "mailbox.json")
    yield tmp_path


@asynccontextmanager
async def orders_worker(client: Client, queue: str) -> AsyncIterator[None]:
    """Run an order worker on a task queue.

    Args:
        client: The connection to the test's Temporal Service.
        queue: The task queue.
    """
    with ThreadPoolExecutor(max_workers=8) as pool:
        async with Worker(
            client,
            task_queue=queue,
            workflows=[OrderWorkflow],
            activities=activities.ALL,
            activity_executor=pool,
        ):
            yield


@pytest.fixture
async def order_worker(env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run an order worker on a private task queue for one test; yields the queue's name."""
    queue = f"orders-test-{uuid.uuid4().hex[:8]}"
    async with orders_worker(env.client, queue):
        yield queue


@pytest.fixture
async def pipeline_worker(env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run a five-step worker on a private task queue for one test; yields the queue's name."""
    queue = f"five-steps-test-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(max_workers=4) as pool:
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[FiveStepProcess],
            activities=pipeline_activities.ALL,
            activity_executor=pool,
        ):
            yield queue


@pytest.fixture
async def purchase_worker(env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run a purchase worker on a private task queue for one test; yields the queue's name."""
    queue = f"purchases-test-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(max_workers=4) as pool:
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[PurchaseWorkflow],
            activities=purchase_activities.ALL,
            activity_executor=pool,
        ):
            yield queue


@pytest.fixture
async def batch_worker(env: WorkflowEnvironment) -> AsyncIterator[str]:
    """Run a batch worker on a private task queue for one test; yields the queue's name."""
    queue = f"statements-test-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(max_workers=8) as pool:
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[BatchWorkflow, StatementWorkflow],
            activities=batch_activities.ALL,
            activity_executor=pool,
        ):
            yield queue


@pytest.fixture(scope="session")
def model_servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Models]:
    """The two scripted models, for the whole test session."""
    servers = Models(tmp_path_factory.mktemp("models"))
    yield servers
    servers.close()


@pytest.fixture
def models_on(model_servers: Models, monkeypatch: pytest.MonkeyPatch) -> Models:
    """The two scripted models, switched on for one test, each with an empty script."""
    monkeypatch.setenv("ENV_FILE", str(model_servers.settings))
    model_servers.model.begin()
    model_servers.other.begin()
    return model_servers


def agent_worker_on(client: Client, queue: str = "") -> Worker:
    """Make an agent worker: the workflows, the model calls, the ordinary tools and the comparisons.

    Args:
        client: The connection to the Temporal Service it works for.
        queue: Its task queue. Empty for a private one.

    Returns:
        The worker, not started yet. It knows its queue's name.
    """
    return Worker(
        client,
        task_queue=queue or f"agent-test-{uuid.uuid4().hex[:8]}",
        workflows=[ConversationWorkflow, PostWorkflow, CompareWorkflow, CheckModelsWorkflow],
        activities=[*agent_activities.ALL, *rerun.ALL],
    )


def privileged_worker_on(client: Client, queue: str) -> Worker:
    """Make the worker of the privileged tools that goes with an agent worker, and nothing else.

    Args:
        client: The connection to the Temporal Service it works for.
        queue: The agent worker's task queue.

    Returns:
        The worker, not started yet.
    """
    return Worker(client, task_queue=agent_shared.privileged_queue(queue), activities=agent_activities.PRIVILEGED)


@pytest.fixture
async def agent_worker(env: WorkflowEnvironment, models_on: Models) -> AsyncIterator[str]:
    """Run an agent worker and its privileged worker for one test; yields the agent's queue's name."""
    async with agent_worker_on(env.client) as worker, privileged_worker_on(env.client, worker.task_queue):
        yield worker.task_queue


@pytest.fixture
async def start(env: WorkflowEnvironment, agent_worker: str) -> AsyncIterator[Callable[[], Chat]]:
    """Makes conversations, and ends them after the test: their timers would hold up the next test that skips time."""
    chats: list[Chat] = []

    def make() -> Chat:
        """Make a conversation."""
        chats.append(Chat(env, agent_worker))
        return chats[-1]

    yield make
    for chat in chats:
        for handle in (chat.workflow, *([chat.post_workflow] if chat.posts else [])):
            with contextlib.suppress(RPCError):  # it has ended by itself
                await handle.terminate()


@pytest.fixture
def tickets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[TicketServer]:
    """A ticket system with one ticket, connected as the product ``gitea``."""
    server = TicketServer()
    server.open(1)
    monkeypatch.setattr(connect_products, "STATE", tmp_path)
    monkeypatch.setattr(connect_call, "LOSE_REPLY", tmp_path / "lose-reply")
    product = connect_products.Product("gitea", "Gitea", "", "/swagger.v1.json", "token {key}", url=server.url)
    monkeypatch.setattr(connect_call, "products", lambda: {"gitea": product})
    yield server
    server.close()
