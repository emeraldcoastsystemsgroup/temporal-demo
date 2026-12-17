"""The conversations of the harnesses that are programs, with Temporal around their loop.

OpenCode has hooks in its loop. Codex, Cline and Antigravity are used as they are, so the same hooks sit in the one
place that every turn passes: the model call, in ``gateway.py``.

    the harness's loop                        here                            Temporal
    ------------------                        ----                            --------
    repeat:
      build the context
      call the model             request  ->  the turn before is over      -> its activity completes
                                              hold until told to go        <- the next turn's activity starts
                                              keep the context, as text
                                              call the model
                                              it does not answer?          -> the activity fails; Temporal retries it
                                              an order? ask a person first -> the workflow waits for the decision
      run the tools it asked for <- answer
    until it asks for no more tools           the program ends             -> the last turn's activity completes

While a call is held the harness only sees a model that takes long to answer. From outside nothing is held: the answer
comes back when the whole reply is ready.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
import secrets
import shlex
from collections.abc import AsyncIterator
from dataclasses import asdict, dataclass, field
from typing import Any

import httpx
from fastapi import Response
from fastapi.responses import StreamingResponse

from . import harnesses, models, shared
from .actions import plain
from .dialects import Chat
from .programs import PROGRAMS, Job
from .record import Record, now_ms
from .sandbox import GATEWAY, HOME, RUN, WORK, sandboxed
from .shared import DECLINED, INSIDE, Answer, Post
from .shop import Shop, ShopError
from .stream import Answer as Said
from .work import Work

RETRYABLE = (408, 409, 425, 429, 500, 502, 503, 504, 529)
"""Answers of a model's server after which the same call may work later."""

TRY_AGAIN = 503
"""What the harness is told for each of them. It tries that again; after a 429, for one, Codex gives up."""

BEAT_SECONDS = 5.0
"""How often a harness that waits for a held call is told that the connection is alive."""

LONGEST_LINE = 2**26
"""The longest line a harness may write, in bytes: one event, with a tool's whole output in it."""

GUARDED = ("order", "decide")
"""The commands of ``shop`` that need a person's agreement."""

INTERRUPTED = "You were interrupted while you were working on this. Go on from where you were:\n\n"
"""What a harness is told when it is started again in the middle of a post."""


class ModelError(Exception):
    """The model did not answer. ``again`` says whether the same call may work later."""

    def __init__(self, text: str, status: int = 503) -> None:
        """Say what went wrong.

        Args:
            text: What went wrong, for people to read.
            status: The HTTP status that says the same.
        """
        super().__init__(text)
        self.status, self.again = status, status in RETRYABLE


@dataclass
class Saved:
    """What a conversation needs to go on after a crash: one small file in its folder."""

    thread: str = ""
    """The harness's own id for the conversation."""
    message_id: str = ""
    """The newest post."""
    finished: bool = True
    """Whether that post is over."""
    context: str = ""
    messages: list[dict[str, Any]] = field(default_factory=list)


class Session:
    """One conversation of one harness: at most one running program, and the piece of work it is on."""

    def __init__(self, name: str, harness: harnesses.Harness) -> None:
        """Pick up the conversation where its file left it.

        Args:
            name: The conversation's id.
            harness: The harness.
        """
        self.token = secrets.token_urlsafe(16)
        """Its part of the gateway's address. The harness knows only its own."""
        self._harness, self._program = harness, PROGRAMS[harness.id]
        self._folder = shared.STATE_DIR / "threads" / f"{name}-{harness.id}"
        self._saved = self._load()
        self._record = Record(self._saved.messages)
        self._post: Post | None = None
        self._work: Work | None = None
        self._new_work = asyncio.Event()
        self._process: asyncio.subprocess.Process | None = None
        self._life: asyncio.Task[None] | None = None
        self._open: dict[str, tuple[str, ...]] = {}  # each question that waits for a person, and its command's words
        self._all_decided = asyncio.Event()
        self._decisions: dict[tuple[str, ...], list[bool]] = {}  # by the command's words

    # -------------------------------------------------------------------------------------- what a worker calls

    @property
    def context(self) -> str:
        """The context that was sent to the model last, or is ready to be sent."""
        return self._saved.context

    @property
    def waiting(self) -> list[str]:
        """The ids of the tool calls that wait for a person."""
        return [ask.rpartition(".")[0] for ask in self._open]

    def written(self, message_id: str) -> list[dict[str, Any]]:
        """Return what the model has written for a post, unfinished text included.

        Args:
            message_id: The post's message. Empty for the newest post.
        """
        return self._record.messages if message_id in ("", self._saved.message_id) else []

    async def run(self, post: Post, name: str, answers: list[Answer]) -> dict[str, Any]:
        """Do one named piece of work. Asking twice for the same name does it once.

        Args:
            post: The post being answered.
            name: The work's name.
            answers: What a person decided since the last piece of work.

        Returns:
            How it ended, what was used, and the context.
        """
        if self._post is None or self._post.message_id != post.message_id:
            await self.stop("another post came")
            self._post, self._work = post, None
        if self._work is None or self._work.name != name:
            self._work = Work(name)
            self._work.context = self._saved.context
            self._new_work.set()
        work = self._work
        if work.report:
            return work.report
        self._decide(answers)
        report = work.next()
        if self._saved.message_id == post.message_id and self._saved.finished:
            work.say("done")  # everything stopped between the end of the post and the end of the activity
        elif self._life is None or self._life.done():
            self._life = asyncio.create_task(self._live(post))
        return await report

    async def stop(self, why: str = "it was stopped") -> None:
        """Stop the harness, if it runs.

        Args:
            why: The reason, for whoever waits for the work.
        """
        if self._life and not self._life.done():
            self._end(why)
            await self._life

    # ------------------------------------------------------------------------------------ the harness's program

    async def _live(self, post: Post) -> None:
        """Run the harness for one post, from the prompt to its end."""
        code, trouble = 1, f"{self._harness.label} could not be run"
        try:
            code, trouble = await self._start(post)
        except (LookupError, OSError) as error:
            trouble = str(error)
        finally:
            self._over(code, trouble)

    def _over(self, code: int, trouble: str) -> None:
        """Say what the harness's end means for the work.

        Args:
            code: Its exit code. Below zero, something killed it.
            trouble: Why it could not finish, if it said so.
        """
        work = self._work
        assert work is not None
        if code < 0 and not (work.report and work.report["status"] == "ended"):
            if not work.report:  # it is started again, with the next attempt or the next turn
                work.say("failed", f"{self._harness.label} was killed")
            return
        self._saved.finished = True
        self._save()
        if not work.report:
            trouble = trouble or (f"{self._harness.label} ended with code {code}" if code else "")
            work.say("ended" if trouble else "done", trouble)

    async def _start(self, post: Post) -> tuple[int, str]:
        """Start the harness in its sandbox, and listen until it ends.

        Returns:
            Its exit code, and why it could not finish, if it said so.
        """
        model = models.find(post.model)
        program = self._harness.program
        if program is None:
            raise LookupError(f"{self._harness.label} is not installed: {self._harness.get}")
        (model,) = await models.serving([model])
        address, folder = f"{GATEWAY}/c/{self.token}", f"{WORK}/{post.workspace.name}"
        job = Job(self._prompt(post), model, address, folder, self._saved.thread, held=post.view == INSIDE)
        launch = self._program.launch(job)
        home = self._folder / "home"
        for name, text in launch.files.items():
            (home / name).parent.mkdir(parents=True, exist_ok=True)
            (home / name).write_text(text, encoding="utf-8")
        post.workspace.mkdir(parents=True, exist_ok=True)
        writable = {home: HOME, post.workspace: folder, shared.GATEWAY_SOCKET: f"{RUN}/gateway.sock"}
        variables = {**launch.variables, "SHOP_URL": f"{address}/shop"}
        command = sandboxed(["/opt/harness", *launch.arguments], program, writable, {}, variables, folder)
        typed = self._folder / "prompt.txt"
        typed.write_text(launch.typed, encoding="utf-8")
        with typed.open("rb") as prompt, (self._folder / "harness.log").open("ab") as log:
            self._process = await asyncio.create_subprocess_exec(
                *command, stdin=prompt, stdout=asyncio.subprocess.PIPE, stderr=log, limit=LONGEST_LINE
            )
        assert self._process.stdout
        trouble = ""
        async for line in self._process.stdout:
            trouble = self._heard(line) or trouble
        return await self._process.wait(), trouble

    def _prompt(self, post: Post) -> str:
        """Choose what the harness is told: the post, or to go on with it after a crash."""
        if self._saved.message_id != post.message_id:
            self._saved.message_id, self._saved.finished = post.message_id, False
            self._record = Record()
            self._save()
            return post.prompt
        if self._saved.thread or not self._record.messages:
            return INTERRUPTED + post.prompt
        done = [part for message in self._record.messages for part in message["content"] if part["type"] == "tool"]
        steps = [f"{json.dumps(part['state']['input'])}\n{_output(part)}" for part in done]
        return f"{INTERRUPTED}{post.prompt}\n\n## What you have done so far\n\n" + "\n\n".join(steps)

    def _heard(self, line: bytes) -> str:
        """Listen to one line of the harness.

        Returns:
            Why it could not finish, when the line says so.
        """
        try:
            event = json.loads(line)
        except ValueError:
            return ""
        if not isinstance(event, dict):
            return ""
        if (thread := self._program.thread(event)) and thread != self._saved.thread:
            self._saved.thread = thread
            self._save()
        return self._program.trouble(event)

    def _end(self, why: str) -> None:
        """Give up on the post, and stop the harness."""
        if self._work and not self._work.report:
            self._work.say("ended", why)
        if self._process and self._process.returncode is None:
            self._process.kill()  # bubblewrap takes everything in the sandbox with it

    # --------------------------------------------------------------------------------------- what the gateway calls

    async def call(self, kind: type[Chat], text: str) -> Response:
        """Answer one model call of the harness.

        Args:
            kind: How the harness talks to a model.
            text: The request's body.

        Returns:
            The answer, in the same dialect.
        """
        assert self._post is not None
        dialect = kind(text, models.find(self._post.model).id, self._program.offers)
        self._record.results(dialect.request["messages"], self._program.result)
        self._saved.context = dialect.context
        self._save()
        if self._post.view == INSIDE:
            return StreamingResponse(self._held(dialect), media_type="text/event-stream")
        work = self._work
        assert work is not None
        work.context = dialect.context
        try:
            answer = await self._ask(dialect, work)
        except ModelError as trouble:
            if not trouble.again:
                self._end(str(trouble))
            status = TRY_AGAIN if trouble.again else trouble.status
            return Response(dialect.error(str(trouble)), status, media_type="application/json")
        return StreamingResponse(self._handed(dialect, answer, work), media_type="text/event-stream")

    async def shop(self, words: list[str], shop: Shop) -> str:
        """Run an order command, if it needs no person's agreement or has it.

        Args:
            words: The command and its arguments.
            shop: The order system.

        Returns:
            What the command prints.

        Raises:
            ShopError: A person said no, or was not asked.
        """
        if words[:1] and words[0] in GUARDED:
            decisions = self._decisions.get(tuple(words))
            if not decisions:
                raise ShopError(
                    "a person must agree to exactly this first; run it by itself, in plain words and numbers"
                )
            if not decisions.pop(0):
                raise ShopError(DECLINED)
        return await shop.run(words)

    async def _held(self, dialect: Chat) -> AsyncIterator[bytes]:
        """From inside: hold a call until Temporal starts the turn, and let Temporal retry it when the model is down.

        Yields:
            Signs of life, then the answer.
        """
        yield dialect.begin()
        if self._work and self._work.running:
            self._work.say("more")
        starting = asyncio.ensure_future(self._next_work())
        async for beat in _beats(starting, dialect):
            yield beat
        work = starting.result()
        work.context = dialect.context
        while True:
            asking = asyncio.ensure_future(self._ask(dialect, work))
            async for beat in _beats(asking, dialect):
                yield beat
            try:
                answer = asking.result()
                break
            except ModelError as trouble:
                if not trouble.again:
                    self._end(str(trouble))
                    return
                work.say("failed", str(trouble))
            async for beat in _beats(asyncio.ensure_future(work.started()), dialect):
                yield beat
        async for piece in self._handed(dialect, answer, work, begun=True):
            yield piece

    async def _handed(self, dialect: Chat, answer: Said, work: Work, begun: bool = False) -> AsyncIterator[bytes]:
        """Hand the answer to the harness, after a person has agreed to what needs it.

        Yields:
            Signs of life, then the answer.
        """
        if not begun:
            yield dialect.begin()
        self._open = {
            f"{tool.id}.{place}": words for tool in answer.tools for place, words in enumerate(_guarded(tool))
        }
        if self._open:
            self._all_decided.clear()
            work.asks = [
                {"id": ask, "action": "shell", "resources": [shlex.join(["shop", *words])]}
                for ask, words in self._open.items()
            ]
            work.say("asks")
            async for beat in _beats(asyncio.ensure_future(self._all_decided.wait()), dialect):
                yield beat
        yield dialect.write(answer)

    async def _next_work(self) -> Work:
        """Wait for the next piece of work that Temporal asks for."""
        while self._work is None or self._work.report:
            self._new_work.clear()
            await self._new_work.wait()
        await self._work.started()
        return self._work

    async def _ask(self, dialect: Chat, work: Work) -> Said:
        """Call the model, and write down what it says as it comes.

        Args:
            dialect: The request.
            work: The work the call belongs to.

        Returns:
            The whole answer.

        Raises:
            ModelError: There was none.
        """
        model = models.find(dialect.request["model"])
        at = now_ms()
        work.sent.append(at)
        message, answer = self._record.begin(model.id, at), Said()
        try:
            if shared.MODEL_DOWN.exists():
                raise ModelError("the model is switched off")
            async with (
                httpx.AsyncClient(headers=model.headers, timeout=httpx.Timeout(None, connect=5)) as http,
                http.stream("POST", f"{model.url}/chat/completions", json=model.prepared(dialect.request)) as reply,
            ):
                if reply.is_error:
                    text = _reason((await reply.aread()).decode(errors="replace"))
                    raise ModelError(f"the model answered HTTP {reply.status_code}: {text}", reply.status_code)
                async for line in reply.aiter_lines():
                    if answer.take(line):
                        self._record.update(message, answer)
            if answer.error or not answer.finished:
                raise ModelError(answer.error or "the model's answer broke off")
        except httpx.TransportError as error:
            self._record.drop(message)
            raise ModelError(f"the model server does not answer: {error}", 502) from error
        except (ModelError, asyncio.CancelledError):
            self._record.drop(message)
            raise
        for tool in answer.tools:
            tool.id = tool.id or f"call_{secrets.token_hex(8)}"
        self._record.finish(message, answer)
        self._save()
        return answer

    def _decide(self, answers: list[Answer]) -> None:
        """Take a person's decisions. One that nobody waits for, after a crash, is left alone."""
        assert self._work is not None
        for answer in answers:
            if words := self._open.pop(answer.id, None):
                self._decisions.setdefault(words, []).append(answer.approved)
        self._work.asks = [ask for ask in self._work.asks if ask["id"] in self._open]
        if answers and not self._open:
            self._all_decided.set()

    # ---------------------------------------------------------------------------------------------- its file

    def _load(self) -> Saved:
        """Read the conversation's file."""
        try:
            return Saved(**json.loads((self._folder / "session.json").read_text(encoding="utf-8")))
        except (OSError, ValueError, TypeError):
            return Saved()

    def _save(self) -> None:
        """Write the conversation's file, in one move."""
        self._saved.messages = self._record.messages
        self._folder.mkdir(parents=True, exist_ok=True)
        draft = self._folder / "session.new"
        draft.write_text(json.dumps(asdict(self._saved)), encoding="utf-8")
        draft.replace(self._folder / "session.json")


class Sessions:
    """Every conversation that was used since the start."""

    def __init__(self) -> None:
        """Start with none. They are found again by their files."""
        self._known: dict[tuple[str, str], Session] = {}

    def of(self, name: str, harness_id: str) -> Session:
        """Find a harness's conversation.

        Args:
            name: The conversation's id.
            harness_id: The harness.

        Returns:
            The conversation, a new one if need be.

        Raises:
            LookupError: There is no such harness.
        """
        if (name, harness_id) not in self._known:
            self._known[name, harness_id] = Session(name, harnesses.find(harness_id))
        return self._known[name, harness_id]

    def by_token(self, token: str) -> Session | None:
        """Find a conversation by its part of the gateway's address.

        Args:
            token: What the harness has in its address.

        Returns:
            The conversation, or None when nobody has that address.
        """
        return next((session for session in self._known.values() if session.token == token), None)


async def _beats(task: asyncio.Future[Any], dialect: Chat) -> AsyncIterator[bytes]:
    """Wait for something, and give signs of life in the meantime.

    Args:
        task: What to wait for. It is given up when the harness hangs up.
        dialect: Knows what the harness takes for a sign of life.

    Yields:
        The signs.
    """
    try:
        while not (await asyncio.wait([task], timeout=BEAT_SECONDS))[0]:
            yield dialect.waiting
    finally:
        if not task.done():
            task.cancel()


def _guarded(tool: Any) -> list[tuple[str, ...]]:
    """Find the order commands in a tool call that need a person's agreement.

    Args:
        tool: The call.

    Returns:
        The words of each command, without ``shop``.
    """
    name, given = plain(tool.name, tool.arguments)
    if name != "shell" or not re.search(rf"\bshop\s+({'|'.join(GUARDED)})\b", given):
        return []
    found: list[tuple[str, ...]] = []
    for line in given.splitlines():
        reader = shlex.shlex(line, posix=True, punctuation_chars=True)
        reader.whitespace_split = True
        try:
            words = list(reader)
        except ValueError:
            continue  # unbalanced quotes: the shell will complain, and the gateway would refuse it
        for place, word in enumerate(words):
            if word == "shop" and words[place + 1 : place + 2] and words[place + 1] in GUARDED:
                rest = words[place + 1 :]
                end = next((index for index, one in enumerate(rest) if set(one) <= set("();<>|&")), len(rest))
                found.append(tuple(rest[:end]))
    return found


def _output(part: dict[str, Any]) -> str:
    """Read the beginning of a recorded tool's output."""
    return "\n".join(item["text"] for item in part["state"].get("content", []))[:1000] or "(it was interrupted)"


def _reason(body: str) -> str:
    """Find the sentence in a server's error."""
    with contextlib.suppress(ValueError, AttributeError, IndexError, TypeError, KeyError):
        found = json.loads(body)
        error = (found[0] if isinstance(found, list) else found)["error"]
        body = error["message"] if isinstance(error, dict) else str(error)
    return " ".join(body.split())[:300] or "no reason given"
