"""Talk to the running harnesses: ask one for work, read what it wrote, stop it.

``connect_to`` gives the right client for a harness. Both have the same methods: OpenCode's talks to its own API, and
the other one to ``runner.py``, which starts the harnesses that are programs.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import time
from abc import ABC, abstractmethod
from dataclasses import asdict
from pathlib import Path
from types import TracebackType
from typing import Any, Self, override

import httpx

from .harness import API_PASSWORD, PROVIDER
from .sandbox import WORK
from .shared import DECLINED, HARNESS_SOCKET, INSIDE, OPENCODE_ID, RUNNER_SOCKET, Answer, Post


class HarnessError(Exception):
    """The harness refused a request."""


class Harness(ABC):
    """A running harness, through its socket file. Use it as ``async with connect_to(...) as harness``."""

    def __init__(self, socket: Path, probe: str, auth: tuple[str, str] | None = None) -> None:
        """Prepare a connection. Nothing is sent yet.

        Args:
            socket: The socket file.
            probe: A path that answers as soon as the harness is ready.
            auth: A name and a password, if it insists on them.
        """
        self._probe = probe
        self._http = httpx.AsyncClient(
            transport=httpx.AsyncHTTPTransport(uds=str(socket)),
            base_url="http://harness",
            auth=auth,
            timeout=httpx.Timeout(30, read=None),  # a turn takes as long as it takes; Temporal has the time limit
        )

    async def __aenter__(self) -> Self:
        """Return the connection, for ``async with``."""
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        """Close the connection."""
        await self._http.aclose()

    async def ready(self, seconds: float = 20) -> bool:
        """Wait until the harness answers.

        Args:
            seconds: The longest time to wait.

        Returns:
            Whether it answered in time.
        """
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            with contextlib.suppress(httpx.TransportError):
                await self._http.get(self._probe)
                return True
            await asyncio.sleep(0.2)
        return False

    async def _post(self, path: str, body: dict[str, Any] | None = None) -> Any:
        """Send one request to the harness.

        Args:
            path: The path on the harness's server.
            body: The JSON body, if any.

        Returns:
            The answer's JSON, or None when it is empty.

        Raises:
            HarnessError: The harness answered with an error.
        """
        response = await self._http.post(path, json=body or {})
        if response.is_error:
            raise HarnessError(f"{response.status_code} from {path}: {response.text[:300]}")
        return response.json() if response.content else None

    @abstractmethod
    async def open(self, post: Post) -> None:
        """Make the post's conversation and its workspace, if they are not there yet, and choose its model.

        Args:
            post: The post whose conversation is needed.
        """

    @abstractmethod
    async def run(self, post: Post, name: str, answers: list[Answer]) -> dict[str, Any]:
        """Do one named piece of work, one turn or one whole post, and return the report when it is over.

        Asking twice for the same name does the work once: the second caller gets the same report.

        Args:
            post: The post being answered.
            name: The work's name, such as the number of the turn.
            answers: What a person decided since the last piece of work.

        Returns:
            How it ended, what was used, and the context.
        """

    @abstractmethod
    async def loaded(self, session: str) -> str:
        """Read the context that a conversation has loaded now: sent to the model, or ready to be sent next.

        Args:
            session: The conversation's id in the harness.

        Returns:
            The context, as text. Empty when the harness has none.
        """

    @abstractmethod
    async def written(self, session: str, message_id: str = "") -> list[dict[str, Any]]:
        """Read what the model has written since a post. A conversation the harness does not know has none.

        Args:
            session: The conversation's id in the harness.
            message_id: The post's message. Without one, the newest post counts.

        Returns:
            One message for each turn, oldest first, unfinished text included.
        """

    @abstractmethod
    async def waiting_tools(self, session: str) -> set[str]:
        """Find the tools that wait for a person's decision now.

        Args:
            session: The conversation's id in the harness.

        Returns:
            The ids of their calls.
        """

    @abstractmethod
    async def stop(self, post: Post) -> None:
        """Interrupt the agent.

        Args:
            post: The post that is being answered.
        """


class OpenCode(Harness):
    """OpenCode, through its own API and the methods that our hooks add to it."""

    def __init__(self) -> None:
        """Prepare a connection."""
        super().__init__(HARNESS_SOCKET, "/api/session/active", ("opencode", API_PASSWORD))

    @override
    async def open(self, post: Post) -> None:
        """Make the post's conversation and its workspace, if they are not there yet, and choose its model.

        The workspace is the agent's working directory: its tools start there, and OpenCode names it to the model in
        every context. The label tells the hooks which view the conversation is in.

        Args:
            post: The post whose conversation is needed.
        """
        post.workspace.mkdir(parents=True, exist_ok=True)
        session = {
            "id": post.session,
            "title": post.session,
            "location": {"directory": f"{WORK}/{post.workspace.name}"},
            "metadata": {"temporal": "turn" if post.view == INSIDE else "post"},
        }
        await self._post("/api/session", session)
        if post.model:
            await self._use(post.session, post.model)

    async def _use(self, session: str, model: str) -> None:
        """Let a conversation go on with another model, from its next call on. What was said so far stays.

        Args:
            session: The conversation's id in the harness.
            model: The model's id.
        """
        now = (await self._http.get(f"/api/session/{session}")).raise_for_status().json()["data"].get("model") or {}
        if now.get("id") != model:
            await self._post(f"/api/session/{session}/model", {"model": {"id": model, "providerID": PROVIDER}})

    @override
    async def run(self, post: Post, name: str, answers: list[Answer]) -> dict[str, Any]:
        """Do one named piece of work, one turn or one whole post, and return the hooks' report when it is over.

        Asking twice for the same name does the work once: the second caller gets the same report.

        Args:
            post: The post being answered.
            name: The work's name, such as the number of the turn.
            answers: What a person decided since the last piece of work.

        Returns:
            The hooks' report: how it ended, what was used, and the context.
        """
        for answer in answers:
            await self._answer(post.session, answer)
        work = {
            "sessionID": post.session,
            "name": name,
            "messageID": post.message_id,
            "text": post.prompt,
            "answered": [answer.id for answer in answers],
        }
        return await self._hooks("run", work)

    @override
    async def loaded(self, session: str) -> str:
        """Read the context that a conversation has loaded now: sent to the model, or ready to be sent next.

        The harness keeps it in memory, so it is empty until the first turn after a restart.

        Args:
            session: The conversation's id in the harness.

        Returns:
            The context, as text.
        """
        return str((await self._hooks("context", {"sessionID": session}))["text"])

    async def _hooks(self, method: str, body: dict[str, Any]) -> dict[str, Any]:
        """Call one of the methods the hooks add to the harness (``opencode/plugins/temporal.ts``).

        The harness loads its hooks once for each workspace, so a call names the conversation's.
        """
        session = (await self._http.get(f"/api/session/{body['sessionID']}")).raise_for_status().json()["data"]
        path = f"/api/rpc/temporal/{method}?location[directory]={session['location']['directory']}"
        while True:
            try:
                output: dict[str, Any] = (await self._post(path, {"input": body}))["output"]
                return output
            except HarnessError as error:
                if "rpc.unavailable" not in str(error):
                    raise
                await asyncio.sleep(0.2)  # the harness has just started, and its hooks are still loading

    async def _answer(self, session: str, answer: Answer) -> None:
        """Give the agent a person's decision. An earlier attempt may have done it already."""
        decision = {"decision": "once"} if answer.approved else {"decision": "reject", "message": DECLINED}
        response = await self._http.post(f"/api/session/{session}/permission/{answer.id}/reply", json=decision)
        if response.status_code != httpx.codes.NOT_FOUND:
            response.raise_for_status()

    @override
    async def written(self, session: str, message_id: str = "") -> list[dict[str, Any]]:
        """Read what the model has written since a post.

        Without a ``message_id`` the newest post counts. A conversation the harness does not know has none.

        Args:
            session: The conversation's id in the harness.
            message_id: The post's message. Without one, the newest post counts.

        Returns:
            One message for each turn, oldest first, unfinished text included.
        """
        response = await self._http.get(f"/api/session/{session}/message", params={"limit": 200})
        if response.status_code == httpx.codes.NOT_FOUND:
            return []
        messages = []
        for message in response.raise_for_status().json()["data"]:  # newest first
            if message["id"] == message_id or (message["type"] == "user" and not message_id):
                break
            if message["type"] == "assistant":
                messages.append(message)
        return messages[::-1]

    @override
    async def waiting_tools(self, session: str) -> set[str]:
        """Find the tools that wait for a person's decision now.

        Args:
            session: The conversation's id in the harness.

        Returns:
            The ids of their calls.
        """
        response = await self._http.get(f"/api/session/{session}/permission")
        if response.status_code == httpx.codes.NOT_FOUND:
            return set()
        return {(ask.get("source") or {}).get("id", "") for ask in response.raise_for_status().json()["data"]}

    @override
    async def stop(self, post: Post) -> None:
        """Interrupt the agent.

        Args:
            post: The post that is being answered.
        """
        await self._post(f"/api/session/{post.session}/interrupt")


class Runner(Harness):
    """A harness that is a program: Codex, Cline or Antigravity, through ``runner.py``."""

    def __init__(self, harness_id: str) -> None:
        """Prepare a connection.

        Args:
            harness_id: The harness.
        """
        super().__init__(RUNNER_SOCKET, "/")
        self._harness = harness_id

    @override
    async def open(self, post: Post) -> None:
        """Nothing to do: the first piece of work makes the conversation and its workspace."""

    @override
    async def run(self, post: Post, name: str, answers: list[Answer]) -> dict[str, Any]:
        """Do one named piece of work, and return the report when it is over."""
        work = {"post": asdict(post), "name": name, "answers": [asdict(answer) for answer in answers]}
        report: dict[str, Any] = await self._post("/run", work)
        return report

    @override
    async def loaded(self, session: str) -> str:
        """Read the context that a conversation has loaded now. It is also there after a restart."""
        return str((await self._look(session))["context"])

    @override
    async def written(self, session: str, message_id: str = "") -> list[dict[str, Any]]:
        """Read what the model has written since a post."""
        return list((await self._look(session, message_id))["messages"])

    @override
    async def waiting_tools(self, session: str) -> set[str]:
        """Find the tools that wait for a person's decision now."""
        return set((await self._look(session))["waiting"])

    @override
    async def stop(self, post: Post) -> None:
        """Interrupt the agent."""
        await self._post("/stop", {"session": post.session, "harness": self._harness})

    async def _look(self, session: str, message_id: str = "") -> dict[str, Any]:
        """Read a conversation as the harness has it now."""
        found = await self._http.get(f"/{self._harness}/{session}", params={"message_id": message_id})
        answer: dict[str, Any] = found.raise_for_status().json()
        return answer


def connect_to(harness_id: str) -> Harness:
    """Prepare a connection to a harness.

    Args:
        harness_id: The harness. Empty for the one that comes with the project.

    Returns:
        Its client.
    """
    return OpenCode() if harness_id in ("", OPENCODE_ID) else Runner(harness_id)
