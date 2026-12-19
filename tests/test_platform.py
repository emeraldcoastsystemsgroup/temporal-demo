"""Releases, encryption, schedules and batches.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import base64
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from temporalio import activity
from temporalio.client import Client, WorkflowHistory
from temporalio.converter import DataConverter
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

import payroll.activities
import payroll.shared
import releases.activities
import reports.activities
from batch.activities import mailbox, render_statement, send_statement
from batch.shared import BatchRequest, Statement
from batch.workflows import BatchWorkflow, StatementWorkflow
from blocks.codec import EncryptionCodec, encrypted_converter, load_codec
from demo import codec_api
from demo.timeline import decode_one, is_encrypted
from payroll.shared import PayRun
from payroll.workflows import PayrollWorkflow
from releases import v1, v2, v2_patched
from releases.check import CANDIDATES, replay
from releases.shared import Invoice
from reports.schedule import define
from reports.shared import ReportRequest
from reports.workflows import ReportWorkflow
from tools import record_histories as histories

# ------------------------------------------------------------------------------------------------ releases


async def _run_invoice(env: WorkflowEnvironment, code: type, terms: float = 60) -> tuple[str, dict[str, str | None]]:
    """Run an invoice on one version; return its result and how each candidate copes with its history."""
    result, history = await _invoice_history(env, code, terms)
    return result, {name: await replay(history, candidate) for name, candidate in CANDIDATES.items()}


async def _invoice_history(env: WorkflowEnvironment, code: type, terms: float = 60) -> tuple[str, WorkflowHistory]:
    """Run an invoice on one version; return its result and its history."""
    queue = f"invoices-test-{uuid.uuid4().hex[:8]}"
    with ThreadPoolExecutor(2) as pool:
        async with Worker(
            env.client, task_queue=queue, workflows=[code], activities=releases.activities.ALL, activity_executor=pool
        ):
            invoice = Invoice(f"invoice-{uuid.uuid4().hex[:8]}", 400.0, terms, step_seconds=0.01)
            handle = await env.client.start_workflow(
                "InvoiceWorkflow", invoice, id=invoice.invoice_id, task_queue=queue, result_type=str
            )
            result = await handle.result()
            history = await handle.fetch_history()
    return result, history


async def test_the_check_catches_an_edit_that_breaks_running_invoices(env: WorkflowEnvironment) -> None:
    result, verdicts = await _run_invoice(env, v1.InvoiceWorkflow)
    assert result == "paid (version 1)"
    assert verdicts["Version 1, unchanged"] is None
    assert "Nondeterminism" in (verdicts["Version 2, dropped in place"] or "")
    assert verdicts["Version 2, patched"] is None


@pytest.mark.parametrize(
    ("code", "result"), [(v2.InvoiceWorkflow, "paid (version 2)"), (v2_patched.InvoiceWorkflow, "paid (patched)")]
)
async def test_new_invoices_take_the_new_step(env: WorkflowEnvironment, code: type, result: str) -> None:
    assert (await _run_invoice(env, code))[0] == result


@pytest.mark.parametrize("build", ["v1", "v2"])
async def test_record_the_invoice_histories(env: WorkflowEnvironment, build: str) -> None:
    """Run an invoice on each build, and keep its history when histories are recorded."""
    code = {"v1": v1.InvoiceWorkflow, "v2": v2.InvoiceWorkflow}[build]
    _, history = await _invoice_history(env, code)
    assert await replay(history, code) is None
    if histories.recording():
        histories.save(f"invoice-{build}", history)


# ------------------------------------------------------------------------------------------------ encryption


def test_a_tampered_or_foreign_payload_is_not_opened() -> None:
    codec = EncryptionCodec(os.urandom(32))
    sealed = codec.seal(DataConverter.default.payload_converter.to_payload("secret"))
    assert b"secret" not in sealed.data and decode_one(codec.open(sealed)) == "secret"
    with pytest.raises(Exception):  # noqa: B017 - any failure will do, as long as it is one
        EncryptionCodec(os.urandom(32)).open(sealed)
    with pytest.raises(ValueError, match="no key"):
        EncryptionCodec(os.urandom(32), "another-key").open(sealed)


def test_a_rotated_key_seals_what_comes_and_the_retired_one_still_opens_what_was() -> None:
    old, new = os.urandom(32), os.urandom(32)
    before = EncryptionCodec(old, "key-1").seal(DataConverter.default.payload_converter.to_payload("before"))
    rotated = EncryptionCodec(new, "key-2", {"key-1": old})
    after = rotated.seal(DataConverter.default.payload_converter.to_payload("after"))
    assert after.metadata["key-id"] == b"key-2", "only the active key seals"
    assert [decode_one(rotated.open(payload)) for payload in (before, after)] == ["before", "after"]
    with pytest.raises(ValueError, match="no key 'key-1' here"):
        EncryptionCodec(new, "key-2").open(before)  # once the old key is gone, so is what it sealed
    renamed = type(before)(metadata={**before.metadata, "key-id": b"key-2"}, data=before.data)
    with pytest.raises(Exception):  # noqa: B017 - the name is sealed in: the value is not passed off as key-2's
        rotated.open(renamed)


def test_the_keyring_comes_from_the_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    old, new = os.urandom(32), os.urandom(32)
    before = EncryptionCodec(old, "key-1").seal(DataConverter.default.payload_converter.to_payload("before"))
    monkeypatch.setenv("SOME_KEY", base64.b64encode(new).decode())
    monkeypatch.setenv("SOME_KEY_ID", "key-2")
    monkeypatch.setenv("SOME_KEY_RETIRED", f" key-0={base64.b64encode(os.urandom(32)).decode()}, "
                       f"key-1={base64.b64encode(old).decode()},")  # fmt: skip
    codec = load_codec("SOME_KEY", tmp_path / "unused.key")
    assert decode_one(codec.open(before)) == "before" and not (tmp_path / "unused.key").exists()
    assert codec.seal(before).metadata["key-id"] == b"key-2"
    monkeypatch.setenv("SOME_KEY_RETIRED", "key-1")
    with pytest.raises(ValueError, match="SOME_KEY_RETIRED: each retired key is written name=base64"):
        load_codec("SOME_KEY", tmp_path / "unused.key")


async def test_a_history_written_before_a_rotation_replays_after_it(env: WorkflowEnvironment) -> None:
    old, new = os.urandom(32), os.urandom(32)
    config = env.client.config()
    config["data_converter"] = encrypted_converter(EncryptionCodec(old, "key-1"))
    sealed_client = Client(**config)
    run = PayRun(f"payroll-{uuid.uuid4().hex[:8]}", "Jordan Example", "EMP-000-1234", "000123456789", 5200.0, 0.01)
    with ThreadPoolExecutor(2) as pool:
        async with Worker(
            sealed_client,
            task_queue="payroll-rotation",
            workflows=[PayrollWorkflow],
            activities=payroll.activities.ALL,
            activity_executor=pool,
        ):
            handle = await sealed_client.start_workflow(
                PayrollWorkflow.run, run, id=run.run_id, task_queue="payroll-rotation"
            )
            await handle.result()
    history = await handle.fetch_history()
    rotated = encrypted_converter(EncryptionCodec(new, "key-2", {"key-1": old}))
    replayed = await Replayer(workflows=[PayrollWorkflow], data_converter=rotated).replay_workflow(
        history, raise_on_replay_failure=False
    )
    assert replayed.replay_failure is None, "a worker after the rotation can still replay the run"
    without = encrypted_converter(EncryptionCodec(new, "key-2"))
    failed = await Replayer(workflows=[PayrollWorkflow], data_converter=without).replay_workflow(
        history, raise_on_replay_failure=False
    )
    assert failed.replay_failure is not None, "without the retired key it cannot"


async def test_the_service_stores_nothing_readable(env: WorkflowEnvironment, monkeypatch: pytest.MonkeyPatch) -> None:
    codec = EncryptionCodec(os.urandom(32))
    config = env.client.config()
    config["data_converter"] = encrypted_converter(codec)
    sealed_client = Client(**config)
    run = PayRun(f"payroll-{uuid.uuid4().hex[:8]}", "Jordan Example", "EMP-000-1234", "000123456789", 5200.0, 0.01)
    with ThreadPoolExecutor(2) as pool:
        async with Worker(
            sealed_client,
            task_queue="payroll-test",
            workflows=[PayrollWorkflow],
            activities=payroll.activities.ALL,
            activity_executor=pool,
        ):
            handle = await sealed_client.start_workflow(
                PayrollWorkflow.run, run, id=run.run_id, task_queue="payroll-test"
            )
            assert (await handle.result())["net"] == 4056.0  # the code sees plain values
    events = [event async for event in env.client.get_workflow_handle(run.run_id).fetch_history_events()]
    stored = b"".join(event.SerializeToString() for event in events)
    assert not [
        value for value in (run.employee, run.employee_number, run.bank_account, "4056") if value.encode() in stored
    ]
    assert is_encrypted(events[0].workflow_execution_started_event_attributes.input.payloads[0])


def test_the_codec_server_decrypts_for_the_web_ui(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(payroll.shared, "KEY_FILE", tmp_path / "payload.key")
    app = FastAPI()
    app.include_router(codec_api.router)
    http = TestClient(app)
    plain = {"payloads": [{"metadata": {"encoding": "anNvbi9wbGFpbg=="}, "data": "ImhpIg=="}]}
    sealed = http.post("/codec/encode", json=plain).json()
    assert sealed["payloads"][0]["data"] != plain["payloads"][0]["data"]
    assert http.post("/codec/decode", json=sealed).json() == plain
    assert http.post("/codec/decode", json={"payloads": 3}).status_code == 400
    assert (tmp_path / "payload.key").stat().st_mode & 0o077 == 0  # the key is readable by its owner only


def test_with_a_token_set_the_codec_server_answers_only_who_carries_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(payroll.shared, "KEY_FILE", tmp_path / "payload.key")
    monkeypatch.setenv("CODEC_TOKEN", "s3cret")
    app = FastAPI()
    app.include_router(codec_api.router)
    http = TestClient(app)
    plain = {"payloads": [{"metadata": {"encoding": "anNvbi9wbGFpbg=="}, "data": "ImhpIg=="}]}
    assert http.post("/codec/encode", json=plain).status_code == 401
    assert http.post("/codec/encode", json=plain, headers={"Authorization": "Bearer wrong"}).status_code == 401
    signed = {"Authorization": "Bearer s3cret"}
    sealed = http.post("/codec/encode", json=plain, headers=signed).json()
    assert http.post("/codec/decode", json=sealed, headers=signed).json() == plain


# ------------------------------------------------------------------------------------------------ schedules


def test_the_schedule_runs_nightly_unless_told_otherwise() -> None:
    assert define().spec.calendars and not define().spec.intervals
    assert define(10).spec.intervals[0].every.total_seconds() == 10


async def test_a_report_totals_the_ledger(env: WorkflowEnvironment, state_dir: Path) -> None:
    (state_dir / "ledger.json").write_text('{"order-1": {"charged": 50, "refunded": 0}, "order-2": {"charged": 20}}')
    with ThreadPoolExecutor(2) as pool:
        async with Worker(
            env.client,
            task_queue="reports-test",
            workflows=[ReportWorkflow],
            activities=reports.activities.ALL,
            activity_executor=pool,
        ):
            line = await env.client.execute_workflow(
                ReportWorkflow.run,
                ReportRequest("Orders", 0.01),
                id=f"report-{uuid.uuid4().hex[:8]}",
                task_queue="reports-test",
            )
    assert line == "Orders: 2 orders, $70.00 net"


# ------------------------------------------------------------------------------------------------ batches


async def test_a_batch_sends_every_statement_once(env: WorkflowEnvironment, batch_worker: str) -> None:
    request = BatchRequest(f"batch-{uuid.uuid4().hex[:8]}", count=30, at_once=10, step_seconds=0.01)
    result = await env.client.execute_workflow(BatchWorkflow.run, request, id=request.batch_id, task_queue=batch_worker)
    assert result == {"sent": 30, "failed": 0, "failed_numbers": []}
    assert mailbox(request.batch_id) == {"requests": 30, "sent": 30}


async def test_one_poisoned_statement_fails_alone_and_the_batch_finishes(env: WorkflowEnvironment) -> None:
    @activity.defn(name="render_statement")
    def poisoned(statement: Statement) -> str:
        """Render every statement but number 7, whose data can never be rendered."""
        if statement.number == 7:
            raise ApplicationError("statement 7 has no customer", non_retryable=True)
        return render_statement(statement)

    queue = f"statements-test-{uuid.uuid4().hex[:8]}"
    request = BatchRequest(f"batch-{uuid.uuid4().hex[:8]}", count=20, at_once=5, step_seconds=0.01)
    with ThreadPoolExecutor(max_workers=8) as pool:
        async with Worker(
            env.client,
            task_queue=queue,
            workflows=[BatchWorkflow, StatementWorkflow],
            activities=[poisoned, send_statement],
            activity_executor=pool,
        ):
            result = await env.client.execute_workflow(
                BatchWorkflow.run, request, id=request.batch_id, task_queue=queue
            )
    assert result == {"sent": 19, "failed": 1, "failed_numbers": [7]}
    assert mailbox(request.batch_id) == {"requests": 19, "sent": 19}


def test_a_repeated_request_sends_nothing() -> None:
    from temporalio.testing import ActivityEnvironment

    statement = Statement("batch-x", 7, 0)
    assert ActivityEnvironment().run(send_statement, statement, "doc") == "sent"
    assert ActivityEnvironment().run(send_statement, statement, "doc") == "already sent"
    assert mailbox("batch-x") == {"requests": 2, "sent": 1}
