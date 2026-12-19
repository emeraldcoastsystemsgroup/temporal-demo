"""The connector's one step for every product, once for each language that carries it out.

A workflow of this file asks for one operation of a product. The step that carries it out runs in Python
(``connect.call``) and then in Java (``connect.Call``, on the worker of the tickets), against the same products over
real HTTP, and both must leave the same history and send the product the same requests.

A workflow in Java that calls a product is in ``test_tickets_languages.py``: the tickets are what uses the connector.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import functools
import json
import threading
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest
from temporalio import workflow
from temporalio.client import WorkflowFailureError, WorkflowHandle, WorkflowHistory
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from connect import call as calling
from connect import products as known
from connect.describe import read
from connect.shared import Call, Once, use

from .languages import asked, java_missing, java_worker, own_server, steps_on
from .ticket_server import DESCRIPTION, TicketServer

HERE = {"owner": "demo", "repo": "checkout", "index": 1}

FORMS: dict[str, Any] = {
    "openapi": "3.1.0",
    "servers": [{"url": "https://x.example/rest"}],
    "components": {"parameters": {"page": {"name": "page", "in": "query"}}},
    "paths": {
        "/tickets/{id}": {
            "parameters": [{"name": "id", "in": "path"}],
            "get": {"summary": "Read  one"},
            "head": {"operationId": "peek"},
            "delete": {"operationId": "drop"},
            "put": {"operationId": "replace", "requestBody": {}},
        },
        "/tickets": {
            "get": {
                "operationId": "list",
                "parameters": [
                    {"$ref": "#/components/parameters/page"},
                    *({"name": name, "in": "query"} for name in ("q", "ok", "none", "rate", "labels")),
                ],
            }
        },
        "/old": {"post": {"operationId": "list", "requestBody": {}}},
    },
}
"""A description in the newer form, with what the older one does not have: a reference, a path before every other
one in the server's address, an operation without a name, and a name that is used twice."""


class Recorder:
    """A product that does nothing but write down what it is asked, over real HTTP."""

    def __init__(self, description: dict[str, Any]) -> None:
        """Start serving on a free port.

        Args:
            description: What it says its API is, at ``/description.json``.
        """
        self.requests: list[dict[str, Any]] = []
        """Every request but those for the description: its method, its address, its body and how it signed in."""
        self.described = 0
        """How often the description was read."""
        outer = self

        class Handler(BaseHTTPRequestHandler):
            """Answers every request with its number."""

            def log_message(self, *args: object) -> None:
                """Keep the test output quiet."""

            def answer(self) -> None:
                """Answer one request."""
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length).decode() if length else None
                said: Any
                if self.path == "/description.json":
                    outer.described += 1
                    said = description
                else:
                    kind, signed = self.headers.get("Content-Type"), self.headers.get("Authorization")
                    outer.requests.append(
                        {"method": self.command, "address": self.path, "body": body, "kind": kind, "signed": signed}
                    )
                    said = {"number": len(outer.requests), "noise": "x" * 100}
                text = json.dumps(said).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(text)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(text)

        for method in ("GET", "HEAD", "PUT", "DELETE", "POST", "PATCH"):
            setattr(Handler, f"do_{method}", Handler.answer)

        self._http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self._http.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self._http.server_port}"

    def close(self) -> None:
        """Stop serving."""
        self._http.shutdown()
        self._http.server_close()


@dataclass
class Shelf:
    """The products of this file, and the files about them that both languages share.

    Attributes:
        tickets: The ticket system, as the product ``gitea``.
        forms: The product that only writes down what it is asked, as ``forms`` and as ``second``.
        folder: Where the descriptions are kept, and the file that loses one answer.
        products: The products as the Python step knows them.
    """

    tickets: TicketServer
    forms: Recorder
    folder: Path
    products: dict[str, known.Product] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """List the products for both languages, and keep a description of the one that is away."""
        places = {
            "gitea": ("Gitea", self.tickets.url, "/swagger.v1.json", "token {key}"),
            "forms": ("Forms", self.forms.url, "/description.json", "Bearer {key}"),
            "second": ("Second", self.forms.url + "/", "/description.json", "Bearer {key}"),
            "away": ("Away", "http://127.0.0.1:9", "/swagger.v1.json", "token {key}"),
        }
        lines = []
        for name, (title, url, description, sign_in) in places.items():
            self.products[name] = known.Product(name, title, "for a test", description, sign_in, url=url)
            lines += [f"[{name}]", f'name = "{title}"', 'about = "for a test"', f'url = "{url}"']
            lines += [f'description = "{description}"', f'sign_in = "{sign_in}"', ""]
        self.listed.write_text("\n".join(lines), encoding="utf-8")
        (self.folder / "settings.env").write_text("", encoding="utf-8")
        (self.folder / "away.json").write_text(json.dumps(DESCRIPTION), encoding="utf-8")

    @property
    def listed(self) -> Path:
        """The file of products that the Java worker reads in place of ``products.toml``."""
        return self.folder / "products.toml"

    @property
    def lose_reply(self) -> Path:
        """The file that makes the next answer to a POST get lost, for both languages."""
        return self.folder / "lose-reply"

    @property
    def settings(self) -> dict[str, str]:
        """The variables of a Java worker's environment that point it at these products and at nothing real."""
        return {
            "CONNECT_PRODUCTS": str(self.listed),
            "CONNECT_STATE": str(self.folder),
            "ENV_FILE": str(self.folder / "settings.env"),
            "FORMS_KEY": "secret",
            "K3S_ADDRESS": "https://127.0.0.1:9",
            "K3S_STATE": str(self.folder / "no-cluster"),
        }

    def fresh(self) -> None:
        """Put the products back as they were: one open ticket, nothing refused, nothing written down."""
        for kept in (self.tickets.issues, self.tickets.comments, self.tickets.refusals, self.tickets.requests):
            kept.clear()
        self.tickets.open(1)
        self.forms.requests.clear()
        self.lose_reply.unlink(missing_ok=True)


@workflow.defn(sandboxed=False)
class CallsAProduct:
    """Asks for one operation of a product, as any workflow does that uses the connector."""

    @workflow.run
    async def run(self, operation: str, call: Call) -> Any:
        """Return what the product answered.

        Args:
            operation: The product and its operation.
            call: The arguments, what to send, what to keep, and what a second attempt may do.

        Returns:
            The answer.
        """
        parts = {"body": call.body, "keep": call.keep, "once": call.once, "repeatable": call.repeatable}
        return await use(operation, "Call the product", call.arguments, **parts)


# ------------------------------------------------------------------------------------------------ the fixtures


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``), that skips time when told.

    Left to skip by itself while a result is awaited, the server's clock can end years further on than the run needed,
    and a Java worker takes no more steps once that clock is far enough ahead of its own. Here a step that waits for
    its next attempt says how long (``carry_out``), and the clock moves that far and no further.
    """
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
def shelf(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Shelf]:
    """The products that both languages call in this file."""
    made = Shelf(TicketServer(), Recorder(FORMS), tmp_path_factory.mktemp("connect"))
    yield made
    made.tickets.close()
    made.forms.close()


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, shelf: Shelf) -> AsyncIterator[str]:
    """Run the Java worker that has the connector's step; yields its task queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "tickets.Worker", **shelf.settings) as queue:
        yield queue


@pytest.fixture(autouse=True)
def same_products(shelf: Shelf, monkeypatch: pytest.MonkeyPatch) -> None:
    """Point the Python step at the products and the files that the Java worker uses."""
    monkeypatch.setattr(known, "STATE", shelf.folder)
    monkeypatch.setattr(calling, "LOSE_REPLY", shelf.lose_reply)
    monkeypatch.setattr(calling, "products", lambda: shelf.products)
    monkeypatch.setenv("FORMS_KEY", "secret")
    shelf.fresh()


@dataclass(frozen=True)
class Desk:
    """Where this file's workflow runs, and where its step can.

    Attributes:
        env: The test's Temporal Service.
        python: The task queue of the Python worker, which has the workflow and the step.
        java: The task queue of the Java worker, which has the step.
        shelf: The products.
    """

    env: WorkflowEnvironment
    python: str
    java: str
    shelf: Shelf

    async def start(self, language: str, operation: str, call: Call) -> WorkflowHandle[Any, Any]:
        """Start the workflow that asks for one operation.

        Args:
            language: The language that carries the step out.
            operation: The product and its operation.
            call: What it is asked for.

        Returns:
            The run's handle.
        """
        return await self.env.client.start_workflow(
            CallsAProduct.run,
            args=[operation, call],
            id=f"connect-{uuid.uuid4().hex[:8]}",
            task_queue=self.python,
            memo=steps_on(self.java if language == "java" else None),
        )


@pytest.fixture
async def desk(env: WorkflowEnvironment, shelf: Shelf, java: str) -> AsyncIterator[Desk]:
    """Run the workflow and Python's step on a task queue of their own, beside the Java worker."""
    queue = f"connect-test-{uuid.uuid4().hex[:8]}"
    async with Worker(env.client, task_queue=queue, workflows=[CallsAProduct], activities=[calling.call_product]):
        yield Desk(env, queue, java, shelf)


# ------------------------------------------------------------------------------------------------ helpers


@dataclass
class Done:
    """What one call did, to compare with the same call carried out in the other language.

    Attributes:
        result: The answer. None when the run failed.
        went: What the run asked Temporal for, and how it ended.
        first: The failure of the step's first attempt, when the test waited for one: its message, its type, its
            finality and the wait it asked for in whole seconds.
        tried: For each step that was tried again, the number of its last attempt and how long it was from the first
            attempt to the last, in whole seconds.
        failed: The failure the step ended with, when it did.
        tickets: What the ticket system was asked.
        forms: What the product that writes everything down was asked.
    """

    result: Any
    went: list[tuple[Any, ...]]
    first: tuple[str, str, bool, int] | None
    tried: list[tuple[int, int]]
    failed: list[tuple[Any, ...]]
    tickets: list[tuple[str, str]]
    forms: list[dict[str, Any]]


def tries(history: WorkflowHistory) -> list[tuple[int, int]]:
    """List the attempts of a run's steps after the first.

    The test server's history does not say why an attempt was made again, so ``first_failure`` asks while it waits.

    Args:
        history: A run's history.

    Returns:
        For each step that was tried again: the number of its last attempt, and how long it was from the first
        attempt to the last in whole seconds.
    """
    found, asked_at = [], {}
    for event in history.events:
        if event.HasField("activity_task_scheduled_event_attributes"):
            asked_at[event.event_id] = event.event_time.ToDatetime()
        if event.HasField("activity_task_started_event_attributes"):
            started = event.activity_task_started_event_attributes
            if started.attempt > 1:
                waited = event.event_time.ToDatetime() - asked_at[started.scheduled_event_id]
                found.append((started.attempt, round(waited.total_seconds())))
    return found


def failures(history: WorkflowHistory) -> list[tuple[Any, ...]]:
    """List the failures that a run's steps ended with.

    Args:
        history: A run's history.

    Returns:
        The message, the type and the finality of each.
    """
    found = []
    for event in history.events:
        if event.HasField("activity_task_failed_event_attributes"):
            failure = event.activity_task_failed_event_attributes.failure
            info = failure.application_failure_info
            found.append((failure.message, info.type, info.non_retryable))
    return found


async def carry_out(desk: Desk, language: str, operation: str, call: Call, retried: bool = False) -> Done:
    """Run the workflow that asks for one operation, to its end.

    Args:
        desk: Where it runs.
        language: The language that carries the step out.
        operation: The product and its operation.
        call: What it is asked for.
        retried: Whether the first attempt is expected to fail and to be made again. Then its failure is read while
            the step waits for the next attempt, which is the only time Temporal shows it, and the test server's
            clock is moved on by the wait.

    Returns:
        What it did.
    """
    handle = await desk.start(language, operation, call)
    first = await first_failure(handle) if retried else None
    ended = asyncio.ensure_future(handle.result())
    if first:
        await desk.env.sleep(first[3] or 1)  # the wait the failure asked for, or the first of the usual ones
    try:
        result = await ended
    except WorkflowFailureError:
        result = None
    history = await handle.fetch_history()
    shelf = desk.shelf
    seen = Done(result, asked(history), first, tries(history), failures(history), [], [])
    seen.tickets, seen.forms = list(shelf.tickets.requests), list(shelf.forms.requests)
    return seen


async def both(
    desk: Desk, operation: str, call: Call, before: Callable[[], object] = lambda: None, retried: bool = False
) -> Done:
    """Carry a call out with the step in Python and then with the step in Java, and expect the same of both.

    Args:
        desk: Where it runs.
        operation: The product and its operation.
        call: What it is asked for.
        before: Puts the products into the state the call is to find. They are as new before it.
        retried: Whether the first attempt is expected to fail and to be made again.

    Returns:
        What the call did with the step in Java, which is what it did with the step in Python.
    """
    seen = []
    for language in ("python", "java"):
        desk.shelf.fresh()
        before()
        seen.append(await carry_out(desk, language, operation, call, retried))
    assert seen[1] == seen[0]
    return seen[1]


async def first_failure(handle: WorkflowHandle[Any, Any]) -> tuple[str, str, bool, int]:
    """Wait until a run's step has failed once and waits for its next attempt.

    Args:
        handle: The run.

    Returns:
        The message, the type and the finality of the failure, and the wait it asked for in whole seconds.
    """
    for _ in range(600):
        waiting = (await handle.describe()).raw_description.pending_activities
        if waiting and waiting[0].HasField("last_failure"):
            info = waiting[0].last_failure.application_failure_info
            wait = round(info.next_retry_delay.ToTimedelta().total_seconds())
            return waiting[0].last_failure.message, info.type, info.non_retryable, wait
        await asyncio.sleep(0.05)
    raise AssertionError("the step never failed")


# ------------------------------------------------------------------------------------------------ the calls


async def test_only_what_is_wanted_enters_the_history(desk: Desk) -> None:
    listed = await both(
        desk,
        "gitea.issueGetComments",
        Call(HERE, keep=["id", "body"]),
        before=lambda: desk.shelf.tickets.write(1, "demo", "yes"),
    )
    assert listed.result == [{"id": 1, "body": "yes"}]
    assert listed.tickets == [("GET", "/repos/demo/checkout/issues/1/comments")]
    whole = await both(desk, "gitea.issueGetIssue", Call(HERE))
    assert whole.result["title"] == "It fails" and whole.result["labels"] == []
    assert whole.went[0][:3] == ("step", "gitea.issueGetIssue", "Call the product")
    assert whole.went[0][4:] == ((30.0, 0.0), (1.0, 2.0, 10.0))


async def test_every_form_of_a_request_is_written_the_same(desk: Desk) -> None:
    asked_for = [
        ("forms.get /tickets/{id}", Call({"id": "x/../y z"})),
        (
            "forms.list",
            Call({"page": 2, "q": "a b/c&d=é~*", "ok": True, "none": None, "rate": 1.5, "labels": ["a", "b c"]}),
        ),
        ("forms.list_", Call({}, {"title": "Grüße", "n": 1, "nested": {"deep": [1, 2.5, None, True]}}, ["number"])),
        ("forms.peek", Call({"id": 7})),
        ("forms.drop", Call({"id": True})),
        ("forms.replace", Call({"id": 1.0}, {"a": 1})),
    ]
    sent = [(await both(desk, operation, call)).forms[0] for operation, call in asked_for]
    assert [(one["method"], one["address"]) for one in sent] == [
        ("GET", "/rest/tickets/x%2F..%2Fy%20z"),
        # A workflow in Python writes a record's fields in the order of their names, and so they arrive.
        ("GET", "/rest/tickets?labels=a&labels=b+c&none=&ok=true&page=2&q=a+b%2Fc%26d%3D%C3%A9~%2A&rate=1.5"),
        ("POST", "/rest/old"),
        ("HEAD", "/rest/tickets/7"),
        ("DELETE", "/rest/tickets/True"),
        ("PUT", "/rest/tickets/1.0"),
    ]
    assert sent[2]["body"] == '{"n":1,"nested":{"deep":[1,2.5,null,true]},"title":"Grüße"}'
    assert [one["kind"] for one in sent] == [None, None, "application/json", None, None, "application/json"]
    assert {one["signed"] for one in sent} == {"Bearer secret"}


@pytest.mark.parametrize(
    ("status", "headers", "final", "wait"),
    [(422, {}, True, 0), (403, {}, True, 0), (503, {}, False, 0), (429, {"Retry-After": "7"}, False, 7)],
)
async def test_a_refusal_says_whether_and_when_to_try_again(
    desk: Desk, status: int, headers: dict[str, str], final: bool, wait: int
) -> None:
    refuse = functools.partial(desk.shelf.tickets.refusals.append, (status, headers))
    seen = await both(desk, "gitea.issueGetIssue", Call(HERE), before=refuse, retried=not final)
    refusal = (f'Gitea answered HTTP {status}: {{"message": "not now"}}', f"Http{status}", final)
    if final:
        assert seen.result is None and seen.failed == [refusal] and not seen.tried
        assert seen.went[-1] == ("failed", "Activity task failed", "")
    else:
        assert seen.result["title"] == "It fails" and not seen.failed
        assert seen.first == (*refusal, wait) and seen.tried == [(2, wait or 1)]


async def test_a_date_says_when_to_come_back(desk: Desk) -> None:
    tickets = desk.shelf.tickets
    for language in ("python", "java"):
        desk.shelf.fresh()
        soon = format_datetime(datetime.now(UTC) + timedelta(seconds=90))
        tickets.refusals.append((429, {"Retry-After": soon}))
        seen = await carry_out(desk, language, "gitea.issueGetIssue", Call(HERE), retried=True)
        assert seen.first is not None and seen.first[1:3] == ("Http429", False), language
        assert 80 <= seen.first[3] <= 90, language
        ((attempt, waited),) = seen.tried
        assert attempt == 2 and 80 <= waited <= 91, language
    past = format_datetime(datetime.now(UTC) - timedelta(days=1))
    refuse = functools.partial(tickets.refusals.append, (429, {"Retry-After": past}))
    seen = await both(desk, "gitea.issueGetIssue", Call(HERE), before=refuse, retried=True)
    assert seen.first is not None and seen.first[3] == 0 and seen.tried == [(2, 1)], "a passed date: the usual wait"
    refuse = functools.partial(tickets.refusals.append, (429, {"Retry-After": "soon"}))
    seen = await both(desk, "gitea.issueGetIssue", Call(HERE), before=refuse, retried=True)
    assert seen.first is not None and seen.first[3] == 0 and seen.tried == [(2, 1)], "nothing readable: the usual wait"


async def test_a_lost_answer_does_not_make_a_second_comment(desk: Desk) -> None:
    call = Call(HERE, {"body": "Hello. <!-- 1 -->"}, ["id"], Once("<!-- 1 -->", "gitea.issueGetComments", HERE))
    seen = await both(desk, "gitea.issueCreateComment", call, before=desk.shelf.lose_reply.touch, retried=True)
    assert seen.result == {"id": 1} and len(desk.shelf.tickets.comments[1]) == 1
    assert seen.first == ("Gitea did it, but its answer was lost", "ConnectionError", False, 0)
    assert seen.tried == [(2, 1)]
    comments = "/repos/demo/checkout/issues/1/comments"
    assert seen.tickets == [("POST", comments), ("GET", comments)] and not desk.shelf.lose_reply.exists()


async def test_a_second_attempt_does_it_when_the_first_one_did_not(desk: Desk) -> None:
    call = Call(HERE, {"body": "Hello. <!-- 1 -->"}, ["id"], Once("<!-- 1 -->", "gitea.issueGetComments", HERE))

    def before() -> None:
        """Somebody else has written, and the first attempt is refused before anything is done."""
        desk.shelf.tickets.write(1, "demo", "something else")
        desk.shelf.tickets.refusals.append((503, {}))

    seen = await both(desk, "gitea.issueCreateComment", call, before, retried=True)
    assert seen.result == {"id": 2} and [method for method, _ in seen.tickets] == ["POST", "GET", "POST"]


async def test_nothing_is_done_twice_when_nobody_can_tell(desk: Desk) -> None:
    def refuse_once() -> None:
        """Refuse the first attempt, so that there is a second one."""
        desk.shelf.tickets.refusals.append((503, {}))

    seen = await both(desk, "gitea.issueCreateComment", Call(HERE, {"body": "Hello"}), refuse_once, retried=True)
    unknown = "issueCreateComment may have been done by an earlier attempt, and nothing says how to look"
    assert seen.failed == [(unknown, "MayBeDone", True)] and not desk.shelf.tickets.comments[1]
    assert [method for method, _ in seen.tickets] == ["POST"]
    closing = Call(HERE, {"state": "closed"}, ["state"], repeatable=True)
    seen = await both(desk, "gitea.issueEditIssue", closing, refuse_once, retried=True)
    assert seen.result == {"state": "closed"} and [method for method, _ in seen.tickets] == ["PATCH", "PATCH"]


async def test_a_product_that_is_away_gives_the_same_short_reason(desk: Desk) -> None:
    reasons = []
    for language in ("python", "java"):
        handle = await desk.start(language, "away.issueGetIssue", Call(HERE))
        try:
            reasons.append(await first_failure(handle))
        finally:
            await handle.terminate()
    reason = "Away gave no answer: ConnectError All connection attempts failed"
    assert reasons[1] == reasons[0] == (reason, "NoAnswer", False, 0)


@pytest.mark.parametrize("name", ["gitea.nothing", "nobody.issueGetIssue", "gitea"])
async def test_an_unknown_operation_is_final(desk: Desk, name: str) -> None:
    seen = await both(desk, name, Call())
    assert seen.failed == [(f"nothing is called {name}", "NoSuchOperation", True)] and not seen.tickets


async def test_a_wrong_argument_is_final(desk: Desk) -> None:
    seen = await both(desk, "gitea.issueGetIssue", Call({"owner": "demo", "repo": "checkout", "color": "red"}))
    assert seen.failed == [("issueGetIssue needs index and does not know color", "WrongArguments", True)]
    assert not seen.tickets


# ------------------------------------------------------------------------------------------------ the description


async def test_a_description_that_one_language_kept_serves_the_other(desk: Desk) -> None:
    shelf = desk.shelf
    kept = shelf.folder / "second.json"
    assert not kept.exists() and shelf.forms.described <= 1  # only "forms" may have read it, under its own name
    read_before = shelf.forms.described
    first = await carry_out(desk, "java", "second.list", Call({"page": 1}))
    assert first.result["number"] == 1 and shelf.forms.described == read_before + 1
    assert set(read(json.loads(kept.read_text(encoding="utf-8")))) == {
        "get /tickets/{id}",
        "peek",
        "drop",
        "replace",
        "list",
        "list_",
    }
    again = await carry_out(desk, "python", "second.list", Call({"page": 1}))
    assert again.result["number"] == 2 and shelf.forms.described == read_before + 1, "Python read the copy Java kept"
    assert again.forms[1]["address"] == again.forms[0]["address"] == "/rest/tickets?page=1"
