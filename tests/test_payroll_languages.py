"""The payroll payment in Java, against the one in Python: the same pay, and nothing readable on the way.

Each test of a payment runs three times: the workflow and the steps in Java; the workflow in Java with the steps in
Python; and the workflow in Python with the steps in Java. The fourth pairing, all in Python, is
``tests/test_platform.py``. Every value is encrypted before it leaves a worker, so in the two mixed pairings each
language reads what the other encrypted, and the tests read a history as someone with the key does.

The codec itself is compared without a workflow: the program ``blocks.Codec`` encrypts and decrypts payloads with
``java/blocks/Codec.java``, and what it writes is opened by ``python/blocks/codec.py``, and the other way round.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import base64
import json
import os
import subprocess
import uuid
from collections.abc import AsyncIterator, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from cryptography.exceptions import InvalidTag
from fastapi import FastAPI
from fastapi.testclient import TestClient
from google.protobuf import json_format
from google.protobuf.message import Message
from temporalio import activity
from temporalio.api.common.v1 import Payload, Payloads
from temporalio.api.failure.v1 import Failure
from temporalio.api.history.v1 import HistoryEvent
from temporalio.client import Client, WorkflowFailureError, WorkflowHandle, WorkflowHistory
from temporalio.converter import DataConverter
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

import payroll.activities
import payroll.shared
from blocks.codec import ENCODING, EncryptionCodec, encrypted_converter, load_codec, load_key
from demo import codec_api
from payroll.shared import PayRun
from payroll.workflows import PayrollWorkflow

from .languages import asked, java_classpath, java_missing, java_worker, own_server, steps_on

FAST = 0.01  # seconds per step
SLOW = 3.0  # seconds per step: long enough to cancel a payment while its pay is being calculated

PAID = {"employee": "Jordan Example", "net": 4056.0, "payment": "$4,056.00 to account ending 6789"}
"""What a payment of 5,200 dollars gross comes to."""

VALUES: list[Any] = ["secret", {"employee": "Jordan Example", "net": 4056.0}, None, 3.5, ["a", 1], "é" * 3000]
"""Values to encrypt: a text, a dictionary, nothing, a number, a list, and one that is longer than a cipher block."""


@pytest.fixture(scope="module")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """A test server for this file alone, in place of the session's (see ``own_server``), that does not skip time.

    Left to skip by itself while a result is awaited, the server's clock often ends ten years further on than the run
    needed, and a Java worker takes no more steps once the server's clock is 292 years ahead of its own. Nothing in
    this file waits for a timer, so the clock is left alone.
    """
    async with own_server() as environment:
        with environment.auto_time_skipping_disabled():
            yield environment


@pytest.fixture(scope="module")
def key() -> bytes:
    """The key that the Java worker and the Python side of this file share."""
    return os.urandom(32)


@pytest.fixture(scope="module")
def codec(key: bytes) -> EncryptionCodec:
    """Python's codec with the key of this file."""
    return EncryptionCodec(key)


@pytest.fixture(scope="module")
def sealed(env: WorkflowEnvironment, codec: EncryptionCodec) -> Client:
    """A connection that encrypts everything it sends, as ``payroll.shared.connect_encrypted`` makes one."""
    return with_codec(env, codec)


@pytest.fixture(scope="module")
async def java(env: WorkflowEnvironment, key: bytes) -> AsyncIterator[str]:
    """Run the payroll worker in Java for the tests of this file, with the file's key; yields its task queue."""
    if missing := java_missing():
        pytest.skip(missing)
    async with java_worker(env, "payroll.Worker", PAYROLL_KEY=base64.b64encode(key).decode()) as queue:
        yield queue


@pytest.fixture
async def payroll_worker(sealed: Client) -> AsyncIterator[str]:
    """Run a payroll worker in Python on a private task queue for one test; yields the queue's name."""
    queue = f"payroll-test-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(max_workers=4) as pool:
        async with Worker(
            sealed,
            task_queue=queue,
            workflows=[PayrollWorkflow],
            activities=payroll.activities.ALL,
            activity_executor=pool,
        ):
            yield queue


def with_codec(env: WorkflowEnvironment, codec: EncryptionCodec) -> Client:
    """Make a connection to the test server that encrypts with a codec.

    Args:
        env: The test's Temporal Service.
        codec: What encrypts and decrypts.

    Returns:
        The connection.
    """
    config = env.client.config()
    config["data_converter"] = encrypted_converter(codec)
    return Client(**config)


@dataclass(frozen=True)
class Payments:
    """Where payments are started in one pairing of languages.

    Attributes:
        client: A connection that holds the key.
        queue: The task queue of the worker whose language runs the workflow.
        steps: The task queue of the worker whose language runs the steps, where it is another.
    """

    client: Client
    queue: str
    steps: str | None

    async def start(self, run: PayRun) -> WorkflowHandle[Any, Any]:
        """Start a payment.

        Args:
            run: The payment.

        Returns:
            The payment's handle.
        """
        return await self.client.start_workflow(
            "PayrollWorkflow", run, id=run.run_id, task_queue=self.queue, memo=steps_on(self.steps)
        )


PAIRINGS = [("java", "java"), ("java", "python"), ("python", "java")]
"""Which language runs the workflow, and which runs the steps."""


@pytest.fixture(params=PAIRINGS, ids=lambda pairing: f"{pairing[0]} workflow, {pairing[1]} steps")
def payments(request: pytest.FixtureRequest, sealed: Client, java: str, payroll_worker: str) -> Payments:
    """One pairing of languages for a test."""
    queues = {"java": java, "python": payroll_worker}
    workflow, steps = (queues[language] for language in request.param)
    return Payments(sealed, workflow, None if steps == workflow else steps)


@pytest.fixture
def python(sealed: Client, payroll_worker: str) -> Payments:
    """The workflow and the steps in Python, to compare a pairing with."""
    return Payments(sealed, payroll_worker, None)


def _run(step_seconds: float = FAST) -> PayRun:
    """Make a payment with an id of its own."""
    return PayRun(
        f"payroll-{uuid.uuid4().hex[:8]}", "Jordan Example", "EMP-000-1234", "000123456789", 5200.0, step_seconds
    )


def parts(message: Message) -> Iterator[Message]:
    """Go through every message inside a message, however deep.

    Args:
        message: A message of the Temporal API, for example an event of a history.

    Yields:
        Each message it holds: in a field, in a list or in a map.
    """
    for _, value in message.ListFields():
        if isinstance(value, Message):
            inside = [value]
        elif isinstance(value, str | bytes | int | float):
            continue  # a plain value
        else:
            inside = list(value.values()) if hasattr(value, "values") else list(value)  # a map, or a list
        for item in inside:
            if isinstance(item, Message):
                yield item
                yield from parts(item)


def payloads(events: list[HistoryEvent]) -> list[Payload]:
    """List every value that a history holds: inputs, results, memos, labels, and what a failure carries.

    Args:
        events: A history's events.

    Returns:
        The payloads, as they are stored.
    """
    return [part for event in events for part in parts(event) if isinstance(part, Payload)]


def opened(history: WorkflowHistory, codec: EncryptionCodec) -> WorkflowHistory:
    """Read a history as someone with the key does: every value decrypted, and every failure with its message.

    Args:
        history: A history as the Temporal Service stores it.
        codec: The codec with the key.

    Returns:
        The same history, readable.
    """
    events = []
    for stored in history.events:
        event = HistoryEvent()
        event.CopyFrom(stored)
        for part in list(parts(event)):
            if isinstance(part, Payload):
                part.CopyFrom(codec.open(part))
        for part in parts(event):
            if isinstance(part, Failure) and part.HasField("encoded_attributes"):
                hidden = json.loads(part.encoded_attributes.data)
                part.message, part.stack_trace = hidden["message"], hidden.get("stack_trace", "")
        events.append(event)
    return WorkflowHistory(history.workflow_id, events)


async def stored(env: WorkflowEnvironment, run: PayRun) -> list[HistoryEvent]:
    """Fetch a payment's history as the Temporal Service has it, through a connection without the key.

    Args:
        env: The test's Temporal Service.
        run: The payment.

    Returns:
        The events.
    """
    return [event async for event in env.client.get_workflow_handle(run.run_id).fetch_history_events()]


async def test_a_payment_asks_for_the_same_steps_and_pays_the_same_as_in_python(
    payments: Payments, python: Payments, codec: EncryptionCodec
) -> None:
    run = _run()
    ours = await python.start(run)
    assert await ours.result() == PAID  # the code sees plain values
    theirs = await payments.start(run)  # the same payment again, once the first has ended
    assert await theirs.result() == PAID
    said = asked(opened(await theirs.fetch_history(), codec))
    assert said == asked(opened(await ours.fetch_history(), codec))
    assert [entry[1:3] for entry in said if entry[0] == "step"] == [
        ("calculate_pay", "Calculate pay"),
        ("pay_employee", "Pay the employee"),
    ]
    assert [entry[1] for entry in said if entry[0] == "result"] == [
        [{"gross": 5200.0, "tax": 1144.0, "net": 4056.0}],
        ["$4,056.00 to account ending 6789"],
    ]


async def test_the_service_stores_nothing_readable_whichever_language_wrote_it(
    env: WorkflowEnvironment, payments: Payments
) -> None:
    run = _run()
    assert await (await payments.start(run)).result() == PAID
    events = await stored(env, run)
    kept = b"".join(event.SerializeToString() for event in events)
    secrets = (run.employee, run.employee_number, run.bank_account, "4056.0", "4,056.00", "Calculate pay")
    assert not [value for value in secrets if value.encode() in kept]
    values = payloads(events)
    # The input, a label and the input of each step (one value, then two), their results and the result: nine
    # values, and one more where the memo says which queue the steps are asked for on.
    assert len(values) == 9 + (1 if payments.steps else 0)
    # Each value is one sealed payload with nothing beside it but the key's name, the same from both languages.
    assert {tuple(sorted(value.metadata.items())) for value in values} == {
        (("encoding", ENCODING), ("key-id", b"demo-key-1"))
    }


@pytest.mark.parametrize("workflow", ["python", "java"])
async def test_a_failure_is_stored_encrypted_and_reaches_the_caller_readable(
    env: WorkflowEnvironment, sealed: Client, codec: EncryptionCodec, java: str, payroll_worker: str, workflow: str
) -> None:
    @activity.defn(name="pay_employee")
    def refused(run: PayRun, net: float) -> str:
        """Fail as a bank does that has no such account, in words that name the account."""
        raise ApplicationError(f"the bank has no account {run.bank_account}", type="NoAccount", non_retryable=True)

    side = Payments(sealed, {"python": payroll_worker, "java": java}[workflow], f"refused-{uuid.uuid4().hex[:8]}")
    assert side.steps is not None
    run = _run()
    with ThreadPoolExecutor(max_workers=4) as pool:
        async with Worker(
            sealed,
            task_queue=side.steps,
            activities=[payroll.activities.calculate_pay, refused],
            activity_executor=pool,
        ):
            handle = await side.start(run)
            with pytest.raises(WorkflowFailureError) as ended:
                await handle.result()
    step = ended.value.cause
    assert isinstance(step, ActivityError) and isinstance(step.cause, ApplicationError)
    assert (step.cause.message, step.cause.type) == ("the bank has no account 000123456789", "NoAccount")
    events = await stored(env, run)
    assert run.bank_account.encode() not in b"".join(event.SerializeToString() for event in events)
    failure = events[-1].workflow_execution_failed_event_attributes.failure
    assert (failure.message, failure.cause.message) == ("Encoded failure", "Encoded failure")
    said = asked(opened(await handle.fetch_history(), codec))
    assert said[-1] == ("failed", "Activity task failed", "")


async def test_a_cancelled_payment_ends_as_cancelled_as_in_python(
    payments: Payments, python: Payments, codec: EncryptionCodec
) -> None:
    said = []
    for side in (python, payments):
        handle = await side.start(_run(SLOW))
        while not (await handle.describe()).raw_description.pending_activities:
            pass  # until the pay is being calculated
        await handle.cancel()
        with pytest.raises(WorkflowFailureError) as ended:
            await handle.result()
        assert isinstance(ended.value.cause, CancelledError)
        status = (await handle.describe()).status
        assert status is not None and status.name == "CANCELED"
        steps = [entry[:3] for entry in asked(opened(await handle.fetch_history(), codec)) if entry[0] != "tries"]
        said.append(steps)
    assert said[1] == said[0] == [("step", "calculate_pay", "Calculate pay"), ("cancelled",)]


# ------------------------------------------------------------------------------------------------ the codec alone


def java_codec(what: str, given: list[Payload], key_file: Path, *key_id: str, **settings: str) -> list[Payload | str]:
    """Encrypt or decrypt payloads with the Java codec: the program ``blocks.Codec``.

    Args:
        what: ``seal`` to encrypt, ``open`` to decrypt.
        given: The payloads.
        key_file: The file that holds the key. The program makes it when it is not there.
        key_id: The key's name, when it is not the demo's.
        settings: Variables of the program's environment; ``PAYROLL_KEY`` holds a key that wins over the file.

    Returns:
        For each payload what the program made of it, or the words with which it refused to.
    """
    lines = "".join(base64.b64encode(payload.SerializeToString()).decode() + "\n" for payload in given)
    command = ["java", "-Xmx384m", "-cp", java_classpath(), "blocks.Codec", what, "PAYROLL_KEY", str(key_file), *key_id]
    environment = {**os.environ, "PAYROLL_KEY": "", **settings}
    said = subprocess.run(
        command, input=lines, capture_output=True, text=True, check=True, timeout=120, env=environment
    )
    answers = said.stdout.splitlines()
    assert len(answers) == len(given)
    return [line[1:] if line.startswith("!") else Payload.FromString(base64.b64decode(line)) for line in answers]


def java_seals(given: list[Payload], key_file: Path, **settings: str) -> list[Payload]:
    """Encrypt payloads with the Java codec.

    Args:
        given: The payloads.
        key_file: The file that holds the key. The program makes it when it is not there.
        settings: Variables of the program's environment; ``PAYROLL_KEY`` holds a key that wins over the file.

    Returns:
        The encrypted payloads.
    """
    made = [answer for answer in java_codec("seal", given, key_file, **settings) if isinstance(answer, Payload)]
    assert len(made) == len(given)
    return made


def plain(value: Any) -> Payload:
    """Make the payload that a worker of either language makes of a value before it encrypts it.

    Args:
        value: The value.

    Returns:
        The payload.
    """
    return DataConverter.default.payload_converter.to_payloads([value])[0]


needs_java = pytest.mark.skipif(bool(java_missing()), reason=java_missing())


@needs_java
def test_python_opens_what_java_sealed_and_java_opens_what_python_sealed(tmp_path: Path) -> None:
    key_file = tmp_path / "payload.key"
    codec = EncryptionCodec(load_key("NO_SUCH_VARIABLE", key_file))  # Python makes the key's file, and Java reads it
    given = [plain(value) for value in VALUES]

    by_java = java_seals(given, key_file)
    assert [codec.open(payload) for payload in by_java] == given
    by_python = [codec.seal(payload) for payload in given]
    assert java_codec("open", by_python, key_file) == given
    assert java_codec("open", given, key_file) == given, "what is not encrypted is left as it is"

    # The same layout, byte for byte: the marks, then a nonce of 12 bytes, the value, and a tag of 16.
    for ours, theirs, value in zip(by_python, by_java, given, strict=True):
        assert dict(theirs.metadata) == dict(ours.metadata) == {"encoding": ENCODING, "key-id": b"demo-key-1"}
        assert len(theirs.data) == len(ours.data) == 12 + len(value.SerializeToString()) + 16
        assert value.data not in theirs.data or not value.data
    assert java_seals(given[:1], key_file)[0].data != by_java[0].data, "a fresh nonce for every value"


@needs_java
def test_java_does_not_open_a_tampered_or_foreign_payload_either(tmp_path: Path) -> None:
    key_file = tmp_path / "payload.key"
    codec = EncryptionCodec(load_key("NO_SUCH_VARIABLE", key_file))
    sealed = codec.seal(plain("secret"))
    tampered = Payload(metadata=sealed.metadata, data=sealed.data[:-1] + bytes([sealed.data[-1] ^ 1]))
    renamed = Payload(metadata={**sealed.metadata, "key-id": b"another-key"}, data=sealed.data)
    foreign = EncryptionCodec(os.urandom(32)).seal(plain("secret"))
    with pytest.raises(ValueError, match="no key") as no_key:
        codec.open(renamed)
    assert java_codec("open", [sealed, tampered, foreign, renamed], key_file) == [
        plain("secret"),
        "cannot be opened",
        "cannot be opened",
        str(no_key.value),  # the words Python refuses it with: no key 'another-key' here
    ]
    # The key's name is sealed into the value: the right key under another name does not open it.
    assert java_codec("open", [renamed], key_file, "another-key") == ["cannot be opened"]
    with pytest.raises(InvalidTag):
        EncryptionCodec(key_file.read_bytes(), "another-key").open(renamed)


@needs_java
def test_after_a_rotation_both_languages_seal_with_the_new_key_and_open_what_the_old_one_sealed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    old, new = os.urandom(32), os.urandom(32)
    keyring = {
        "PAYROLL_KEY": base64.b64encode(new).decode(),
        "PAYROLL_KEY_ID": "demo-key-2",
        "PAYROLL_KEY_RETIRED": f"demo-key-1={base64.b64encode(old).decode()}",
    }
    for name, value in keyring.items():
        monkeypatch.setenv(name, value)
    python = load_codec("PAYROLL_KEY", tmp_path / "unused.key")
    before = [EncryptionCodec(old).seal(plain(value)) for value in VALUES]  # sealed before the rotation
    key_file = tmp_path / "unused.key"
    assert java_codec("open", before, key_file, **keyring) == [plain(value) for value in VALUES]
    by_java = java_seals([plain("after")], key_file, **keyring)
    assert by_java[0].metadata["key-id"] == b"demo-key-2" and python.open(by_java[0]) == plain("after")
    assert java_codec("open", [python.seal(plain("after"))], key_file, **keyring) == [plain("after")]
    without = {**keyring, "PAYROLL_KEY_RETIRED": ""}
    assert java_codec("open", before[:1], key_file, **without) == ["no key 'demo-key-1' here"]
    with pytest.raises(subprocess.CalledProcessError) as refused:
        java_codec("open", before[:1], key_file, **{**keyring, "PAYROLL_KEY_RETIRED": "demo-key-1"})
    assert "PAYROLL_KEY_RETIRED: each retired key is written name=base64" in refused.value.stderr


@needs_java
def test_java_makes_the_key_file_as_python_does_and_a_key_in_the_environment_wins(tmp_path: Path) -> None:
    key_file = tmp_path / "state" / "payload.key"
    by_java = java_seals([plain("secret")], key_file)  # no file yet: Java makes it, in a folder it makes
    assert key_file.stat().st_size == 32
    assert key_file.stat().st_mode & 0o077 == 0  # the key is readable by its owner only
    assert [path.name for path in key_file.parent.iterdir()] == ["payload.key"]
    codec = EncryptionCodec(load_key("NO_SUCH_VARIABLE", key_file))
    assert [codec.open(payload) for payload in by_java] == [plain("secret")]
    another = os.urandom(32)
    by_variable = java_seals([plain("secret")], key_file, PAYROLL_KEY=base64.b64encode(another).decode())
    assert [EncryptionCodec(another).open(payload) for payload in by_variable] == [plain("secret")]
    assert key_file.read_bytes() != another


async def test_the_pages_codec_server_reads_what_a_java_worker_with_the_demos_key_file_wrote(
    env: WorkflowEnvironment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if missing := java_missing():
        pytest.skip(missing)
    # A Java worker with no key in its environment makes the key's file where Python's worker and the pages look.
    monkeypatch.delenv("PAYROLL_KEY", raising=False)
    monkeypatch.setattr(payroll.shared, "KEY_FILE", tmp_path / "payload.key")
    async with java_worker(env, "payroll.Worker", PAYROLL_KEY="", PAYROLL_STATE=str(tmp_path)) as queue:
        client = with_codec(env, payroll.shared.codec())
        run = _run()
        assert await client.execute_workflow("PayrollWorkflow", run, id=run.run_id, task_queue=queue) == PAID
    events = await stored(env, run)
    sent = Payloads(payloads=[*events[0].workflow_execution_started_event_attributes.input.payloads])
    sent.payloads.extend(events[-1].workflow_execution_completed_event_attributes.result.payloads)

    app = FastAPI()
    app.include_router(codec_api.router)
    http = TestClient(app)
    answer = http.post("/codec/decode", json=json_format.MessageToDict(sent))
    assert answer.status_code == 200
    shown = [json.loads(base64.b64decode(payload["data"])) for payload in answer.json()["payloads"]]
    assert shown[0]["employee"] == "Jordan Example" and shown[0]["bank_account"] == "000123456789"
    assert shown[1] == PAID
    # And what a person types into the Web UI, which the pages encrypt, is opened by the Java codec.
    typed = json_format.MessageToDict(Payloads(payloads=[plain({"gross": 5200.0})]))
    encrypted = json_format.Parse(json.dumps(http.post("/codec/encode", json=typed).json()), Payloads())
    assert java_codec("open", list(encrypted.payloads), tmp_path / "payload.key") == [plain({"gross": 5200.0})]
