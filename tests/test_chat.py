"""The agent chat page: the list of conversations, the files of a workspace, the stored values and the live turns.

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
from temporalio.testing import WorkflowEnvironment

from agent import blobs, shared
from agent.history import Activity, PostRecord, Wait, read_post
from agent.shared import (
    PREVIEW,
    BlobRef,
    Conversation,
    ModelCall,
    ModelReply,
    ModelRequest,
    Post,
    ToolCall,
    ToolRequest,
    ToolUse,
    conversation_id,
)
from agent.start import title_memo
from agent.workflows import ConversationWorkflow
from blocks.codec import EncryptionCodec, encrypted_converter
from demo import chat_api, chat_store

QUEUE = "nobody-works-here"
"""A task queue without a worker: these tests only look at workflows, they do not run them."""


@pytest.fixture
def page() -> Iterator[TestClient]:
    """Serve the chat's addresses. ``conftest.state_dir`` has put the workspaces in a temporary folder."""
    app = FastAPI()
    app.include_router(chat_api.router)
    with TestClient(app) as client:
        yield client


async def test_the_list_has_one_entry_for_each_conversation(quiet_server: WorkflowEnvironment) -> None:
    chats = [uuid.uuid4().hex[:8] for _ in range(2)]
    handles = [
        await quiet_server.client.start_workflow(
            ConversationWorkflow.run, Conversation(chat), id=conversation_id(chat), task_queue=QUEUE, memo=memo
        )
        for chat, memo in zip(chats, [title_memo("What is a saga?"), title_memo("Order  2\nlaptops")], strict=True)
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
    assert [(entry["chat"], entry["title"], entry["open"]) for entry in found] == [
        (chats[1], "Order 2 laptops", True),
        (chats[0], "What is a saga?", True),
    ]
    await handles[0].terminate()
    assert [entry["open"] for entry in await chat_store.conversations(client, limit=10)] == [True, False]  # type: ignore[arg-type]
    await handles[1].terminate()


def test_the_page_lists_and_shows_the_files_of_one_workspace(page: TestClient) -> None:
    assert page.get("/api/chat/a1/files").json()["files"] == []
    workspace = shared.workspace("a1")
    (workspace / "src").mkdir(parents=True)
    (workspace / "src" / "page.html").write_text("<script>alert(1)</script>")
    assert page.get("/api/chat/a1/files").json() == {
        "workspace": str(workspace),
        "files": [{"name": "src/page.html", "size": 25}],
    }
    answer = page.get("/api/chat/a1/files/src/page.html")
    assert answer.text == "<script>alert(1)</script>"
    assert answer.headers["content-type"].startswith("text/plain")
    assert answer.headers["x-content-type-options"] == "nosniff"
    assert page.get("/api/chat/b2/files").json()["files"] == []


def test_a_file_outside_the_workspace_is_never_shown(page: TestClient, tmp_path: Path) -> None:
    (tmp_path / "private.txt").write_text("private")
    workspace = shared.workspace("a1")
    workspace.mkdir(parents=True)
    (workspace / "link.txt").symlink_to(tmp_path / "private.txt")
    (workspace / "folder").symlink_to(tmp_path)
    assert page.get("/api/chat/a1/files").json()["files"] == []
    for name in ("link.txt", "folder/private.txt", "..%2F..%2Fprivate.txt", "%2e%2e/%2e%2e/private.txt"):
        assert page.get(f"/api/chat/a1/files/{name}").status_code == 404, name


def test_a_conversations_id_cannot_name_another_folder(page: TestClient) -> None:
    page.app.state.scenarios = SimpleNamespace(stage=SimpleNamespace(client=None))  # type: ignore[attr-defined]
    page.app.state.pool = None  # type: ignore[attr-defined]
    answer = page.post("/api/chat/posts", json={"text": "hello", "chat": "../../elsewhere"})
    assert answer.status_code == 400
    assert page.get("/api/chat/a.b/files").status_code == 400


def test_a_large_value_is_kept_once_and_read_back_as_it_was() -> None:
    first, again = blobs.put(b"the context", "a1"), blobs.put(b"the context", "a1")
    assert first == again == BlobRef(first.cid, 0, "a1") and len(first.cid) == 64
    assert blobs.get(first) == b"the context"
    assert [path.name for path in (shared.STATE_DIR / "blobs" / "a1").iterdir()] == [first.cid]
    assert blobs.get_json(blobs.put_json({"messages": ["é"]}, "a1")) == {"messages": ["é"]}
    (shared.STATE_DIR / "blobs" / "a1" / first.cid).write_bytes(b"another context")
    with pytest.raises(blobs.BlobError, match="changed"):
        blobs.get(first)
    with pytest.raises(blobs.BlobError, match="not kept"):
        blobs.get(BlobRef("0" * 64, 0, "a1"))
    with pytest.raises(ValueError):
        blobs.put(b"x", "../elsewhere")


def test_only_a_long_text_is_kept_beside_the_history() -> None:
    assert blobs.keep("short", "a1") == ("short", None)
    long = "x" * (PREVIEW + 1)
    preview, ref = blobs.keep(long, "a1")
    assert preview == long[:PREVIEW] and ref is not None
    assert blobs.whole(preview, ref) == long


def test_the_live_turns_say_how_far_each_tool_is() -> None:
    def reply(*calls: ToolCall) -> ModelReply:
        """What one model call answered."""
        return ModelReply("", list(calls), call=ModelCall("scripted", 1.0, 0.1, 0.2, 100, 7))

    order = ToolCall("shop", '{"command": "order dock 10"}', "call-0")
    stock = ToolCall("shop", '{"command": "stock dock"}', "call-1")
    declined = ToolUse("shop", "order dock 10", shared.DECLINED, ok=False, id="call-0")
    done = ToolUse("shop", "stock dock", '{"in_stock": 3}', ok=True, id="call-1")
    first = Activity("Agentic turn 1", "call_model", 1.0, reply=reply(order, stock))
    second = Activity("Agentic turn 2", "call_model", 5.0, asked=ModelRequest("a1", 1, 2, results=[declined, done]))
    second.reply = reply(stock, order)
    running = Activity("Tool: shop: stock dock", "run_tool", 6.0, asked=ToolRequest("a1", stock))
    post = PostRecord("post-a1-1", 1, "Order a dock", 0.0, None, [first, second, running], [Wait(5.0), Wait(7.0)])
    one, two = chat_api.live_turns(post)
    assert [(tool["input"], tool["state"], tool["output"]) for tool in one["tools"]] == [
        ("order dock 10", "error", shared.DECLINED),
        ("stock dock", "completed", '{"in_stock": 3}'),
    ]
    assert [tool["state"] for tool in two["tools"]] == ["running", "asks"]
    assert (one["done"], one["tokens_in"], one["model"]) == (True, 100, "scripted")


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
