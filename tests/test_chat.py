"""The agent chat page: the list of conversations, and the files of a workspace.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
import uuid
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from temporalio.api.history.v1 import HistoryEvent
from temporalio.client import WorkflowExecution
from temporalio.converter import DataConverter
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment

from agent import shared
from agent.activities import MOST_STORED, fits
from agent.history import read_post
from agent.shared import INSIDE, OUTSIDE, Conversation, Outcome, Post, conversation_id
from agent.start import title_memo
from agent.workflows import ConversationWorkflow, PostWorkflow
from blocks.codec import EncryptionCodec, encrypted_converter
from demo import chat_api, chat_store

QUEUE = "nobody-works-here"
"""A task queue without a worker: these tests only look at workflows, they do not run them."""


@pytest.fixture
def page(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    """Serve the chat's addresses, with the workspaces in a temporary folder."""
    monkeypatch.setattr(shared, "WORKSPACES", tmp_path / "work")
    app = FastAPI()
    app.include_router(chat_api.router)
    with TestClient(app) as client:
        yield client


async def test_the_list_has_one_entry_for_each_conversation(quiet_server: WorkflowEnvironment) -> None:
    chat, other = uuid.uuid4().hex[:8], uuid.uuid4().hex[:8]
    posts = [Post(chat, 1, "What is a saga?"), Post(chat, 2, "And an example?")]
    handles = [
        await quiet_server.client.start_workflow(
            ConversationWorkflow.run,
            Conversation(other),
            id=conversation_id(other),
            task_queue=QUEUE,
            memo=title_memo("Order  2\nlaptops"),
        ),
        *[
            await quiet_server.client.start_workflow(PostWorkflow.run, post, id=post.id, task_queue=QUEUE)
            for post in posts
        ],
    ]

    async def search(query: str, limit: int) -> AsyncIterator[WorkflowExecution]:
        """Answer the search as a Temporal Service does, newest first; the test server has none."""
        assert query == chat_store.CONVERSATIONS
        for handle in reversed(handles[-limit:]):
            yield await handle.describe()

    client = SimpleNamespace(
        list_workflows=search,
        get_workflow_handle=quiet_server.client.get_workflow_handle,
        data_converter=quiet_server.client.data_converter,
    )
    found = await chat_store.conversations(client, limit=10)  # type: ignore[arg-type]
    assert [(entry["view"], entry["chat"], entry["title"], entry["open"]) for entry in found] == [
        (INSIDE, chat, "What is a saga?", True),  # two posts, one conversation; its title comes from the history
        (OUTSIDE, other, "Order 2 laptops", True),  # its title comes from the memo
    ]
    await handles[0].terminate()
    assert [entry["open"] for entry in await chat_store.conversations(client, limit=10)] == [True, False]  # type: ignore[arg-type]


def test_the_page_lists_and_shows_the_files_of_one_workspace(page: TestClient) -> None:
    assert page.get("/api/chat/inside/a1/files").json()["files"] == []
    workspace = shared.Post("a1", 1, "").workspace
    (workspace / "src").mkdir(parents=True)
    (workspace / "src" / "page.html").write_text("<script>alert(1)</script>")
    assert page.get("/api/chat/inside/a1/files").json() == {
        "workspace": str(workspace),
        "files": [{"name": "src/page.html", "size": 25}],
    }
    answer = page.get("/api/chat/inside/a1/files/src/page.html")
    assert answer.text == "<script>alert(1)</script>"
    assert answer.headers["content-type"].startswith("text/plain")
    assert answer.headers["x-content-type-options"] == "nosniff"
    assert page.get("/api/chat/outside/a1/files").json()["files"] == []


def test_a_file_outside_the_workspace_is_never_shown(page: TestClient, tmp_path: Path) -> None:
    (tmp_path / "private.txt").write_text("private")
    workspace = shared.Post("a1", 1, "").workspace
    workspace.mkdir(parents=True)
    (workspace / "link.txt").symlink_to(tmp_path / "private.txt")
    (workspace / "folder").symlink_to(tmp_path)
    assert page.get("/api/chat/inside/a1/files").json()["files"] == []
    for name in ("link.txt", "folder/private.txt", "..%2F..%2Fprivate.txt", "%2e%2e/%2e%2e/private.txt"):
        assert page.get(f"/api/chat/inside/a1/files/{name}").status_code == 404, name


def test_a_conversations_id_cannot_name_another_folder(page: TestClient) -> None:
    page.app.state.scenarios = SimpleNamespace(stage=SimpleNamespace(client=None))  # type: ignore[attr-defined]
    page.app.state.pool = None  # type: ignore[attr-defined]
    answer = page.post("/api/chat/posts", json={"view": "outside", "text": "hello", "chat": "../../elsewhere"})
    assert answer.status_code == 400


def test_a_turn_too_large_to_store_ends_with_a_clear_answer_instead_of_retries():
    small = Outcome("done", context="x" * 1000)
    assert fits(small) is small
    with pytest.raises(ApplicationError) as refused:
        fits(Outcome("done", context="x" * MOST_STORED))
    assert refused.value.non_retryable and refused.value.type == "TooLargeToStore"
    assert "Temporal stores at most 2 MB in one value" in refused.value.message


def test_a_sandbox_the_system_forbids_is_explained(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    import subprocess

    from agent import sandbox

    switch = tmp_path / "apparmor_restrict_unprivileged_userns"
    switch.write_text("1\n")
    refused = subprocess.CompletedProcess(["bwrap"], 1, "", "bwrap: setting up uid map: Permission denied\n")
    monkeypatch.setattr(sandbox, "RESTRICTED", switch)
    monkeypatch.setattr(sandbox.shutil, "which", lambda name: "/usr/bin/bwrap")
    monkeypatch.setattr(sandbox.subprocess, "run", lambda *arguments, **options: refused)
    why = sandbox.problem()
    assert "kernel.apparmor_restrict_unprivileged_userns is 1" in why and "Let bubblewrap make its sandbox" in why
    assert "setting up uid map: Permission denied" in why
    assert not sandbox.available()
    monkeypatch.setattr(sandbox.shutil, "which", lambda name: None)
    assert sandbox.problem() == "The agent's sandbox needs bubblewrap: sudo apt install bubblewrap"


async def test_an_encrypted_history_is_read_through_the_codec_by_both_readers() -> None:
    converter = encrypted_converter(EncryptionCodec(os.urandom(32)))
    post = Post("1216101500", 2, "the secret question")
    [sealed] = await converter.encode([post])
    started = HistoryEvent(event_id=1)
    started.workflow_execution_started_event_attributes.workflow_type.name = "PostWorkflow"
    started.workflow_execution_started_event_attributes.input.payloads.append(sealed)
    started.event_time.FromSeconds(1_797_000_000)

    async def events() -> AsyncIterator[HistoryEvent]:
        """The history Temporal stores: one start, its input encrypted."""
        yield started

    client = SimpleNamespace(
        data_converter=converter, get_workflow_handle=lambda _: SimpleNamespace(fetch_history_events=events)
    )
    assert b"secret" not in sealed.data
    assert (await read_post(client, post.id, 2)).text == "the secret question"  # type: ignore[arg-type]
    assert await chat_store._read(client, sealed, Post) == post  # type: ignore[arg-type]
    with pytest.raises(Exception):  # noqa: B017 - the converter alone, without the codec, cannot read it
        DataConverter.default.payload_converter.from_payload(sealed, Post)
