"""The models the agent can use: where each one is, which one is the default, and how to ask one a question.

``providers.toml`` knows the places that speak the chat-completions API, and are called directly. Cline's library knows
some two hundred more, and calls those (``library.py``). ``.env`` says which of them are used, with which models and
keys; the page's form for a provider writes it (``setup.py``). The default is
``AGENT_MODEL``, or the first model, until a person or the monthly check (``tune.py``) chooses another; that choice is
kept in ``python/agent/state/default-model.json``.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import copy
import functools
import json
import time
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import httpx

from blocks.settings import listed, setting

from . import library, shared

PROVIDERS_FILE = Path(__file__).parent / "providers.toml"

STAND_IN_SIGNATURE = {"google": {"thought_signature": "skip_thought_signature_validator"}}
"""What Google's API wants to see on a tool call that another model made, so that a conversation can move to Gemini."""

REMEMBERED_SECONDS = 300
"""For how long a server on somebody else's computer is not asked again what it has."""

CALLED = " as "
"""Between a model's own name and what people call it: ``local-model as Llama 3.3 70B``."""


@dataclass(frozen=True)
class Provider:
    """A place models come from. ``providers.toml`` explains each field."""

    id: str
    label: str
    url: str
    key: bool = True
    local: bool = False
    also: tuple[str, ...] = ()
    suggests: tuple[str, ...] = ()
    signed: bool = False
    template: bool = False
    cline: str = ""
    """Its id in Cline's library, when that is another one than here."""
    through_library: bool = False
    """Whether Cline's library calls it. The others are called directly."""

    @property
    def known(self) -> dict[str, Any]:
        """What Cline's library knows about it: see ``catalogue.mjs``. Empty when it does not know it."""
        return library.catalogue().get(self.cline or self.id, {})

    def name_of(self, what: str) -> str:
        """Name one of its settings.

        Args:
            what: ``API_KEY``, ``MODELS``, ``URL`` or ``READS``.

        Returns:
            The setting's name, such as ``GROQ_API_KEY``.
        """
        return library.field_setting(self.id, what)

    def model(self, entry: str) -> Model:
        """Make a model from its entry in ``.env``.

        Args:
            entry: The name its server knows it by, and after ``as`` what people call it.

        Returns:
            The model.
        """
        served, _, label = entry.partition(CALLED)
        plain = served.rsplit("/", 1)[-1].partition(":")[0]
        none: dict[str, Any] = {}
        listed = next((one for one in self.known.get("models", []) if one["id"] == served), none)
        price = listed.get("price") or {}
        address = library.address(self.id) if self.through_library else setting(self.name_of("URL"), self.url)
        return Model(
            id=served if self.local else f"{self.id}/{served}",
            label=label or (served if self.local else plain),
            url=address.rstrip("/"),
            reads=int(setting(self.name_of("READS"), "0")) or listed.get("reads"),
            price=(0.0, 0.0) if self.local else (price["input"], price["output"]) if "output" in price else None,
            served=served,
            provider=self,
        )


@dataclass(frozen=True)
class Model:
    """One model and the server it is on. Its key is looked up when it is needed, and is never part of it."""

    id: str
    label: str
    url: str
    provider: Provider
    served: str = ""
    """The name its server knows it by."""
    reads: int | None = None
    """The most tokens it can read, if that is known."""
    up: bool = True
    """Whether its server answers. ``serving`` finds out."""
    price: tuple[float, float] | None = None
    """The dollars for a million tokens read, and written, if that is known. Nothing on this computer."""

    @property
    def name(self) -> str:
        """What the pages call it. One on somebody else's computer says whose."""
        return self.label if self.provider.local else f"{self.label} on {self.provider.label}"

    @property
    def where(self) -> str:
        """The address of its server. One that Cline's library calls is reached through the library's own address."""
        if not self.provider.through_library:
            return self.url
        return setting(self.provider.name_of("URL")) or str(self.provider.known.get("address", ""))

    @property
    def headers(self) -> dict[str, str]:
        """What its server wants to see with every request."""
        if self.provider.through_library:
            return {"Authorization": f"Bearer {library.token()}"}
        secret = setting(self.provider.name_of("API_KEY"))
        return {"Authorization": f"Bearer {secret}"} if secret else {}

    def prepared(self, request: dict[str, Any]) -> dict[str, Any]:
        """Address a request to this model, in the form its server accepts.

        Args:
            request: A chat-completions request, made for any model.

        Returns:
            The same request with this model's name. The messages and tools stay as they are, except that a server
            that insists on signed tool calls gets a stand-in for the ones another model made.
        """
        ready = {**request, "model": self.served}
        if not self.provider.template:
            ready.pop("chat_template_kwargs", None)
        if self.provider.signed:
            ready["messages"] = copy.deepcopy(request["messages"])
            for message in ready["messages"]:
                for call in message.get("tool_calls") or []:
                    call.setdefault("extra_content", STAND_IN_SIGNATURE)
        return ready


@functools.cache
def providers() -> list[Provider]:
    """List every place a model can come from, used or not."""
    entries: list[dict[str, Any]] = tomllib.loads(PROVIDERS_FILE.read_text(encoding="utf-8"))["provider"]
    for entry in entries:
        entry.update({name: tuple(value) for name, value in entry.items() if isinstance(value, list)})
    direct = [Provider(**entry) for entry in entries]
    covered = {provider.cline or provider.id for provider in direct}
    return direct + [
        Provider(name, known["name"], "", key=not known["free_of_key"], through_library=True)
        for name, known in library.catalogue().items()
        if name not in covered
    ]


def offered() -> list[Model]:
    """List the models that ``.env`` switches on, the local ones first.

    Returns:
        The models. A provider that needs a key and has none is left out.
    """
    found = []
    for provider in providers():
        if provider.key and not setting(provider.name_of("API_KEY")):
            continue
        found += [provider.model(entry) for entry in listed(provider.name_of("MODELS"))]
    return found


def checked() -> list[Model]:
    """List the models that the monthly check may use: the ones ``AGENT_CHECK_MODELS`` names, else the local ones.

    The check runs by itself, so it must not use up a key that somebody pays for unless a person says so.

    Returns:
        The models.
    """
    named = listed("AGENT_CHECK_MODELS")
    return [model for model in offered() if (model.id in named if named else model.provider.local)]


def needs_library() -> bool:
    """Tell whether a model is switched on that Cline's library calls, so its service has to run."""
    return any(model.provider.through_library for model in offered())


def find(model_id: str) -> Model:
    """Find a model by its id.

    Args:
        model_id: The model's id. Empty for the default.

    Returns:
        The model.

    Raises:
        LookupError: It is not switched on.
    """
    wanted = model_id or str(default()["model"])
    found = next((model for model in offered() if model.id == wanted), None)
    if found is None:
        raise LookupError(f"there is no model {wanted}" if wanted else "no model is switched on; see .env.example")
    return found


def default() -> dict[str, Any]:
    """Read which model new conversations use, and why.

    Returns:
        The model's id, the reason, and when it was chosen. Without a choice, ``AGENT_MODEL`` or the first model.
    """
    known = [model.id for model in offered()]
    try:
        choice: dict[str, Any] = json.loads(_choice_file().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        choice = {}
    if choice.get("model") in known:
        return choice
    if (named := setting("AGENT_MODEL")) in known:
        return {"model": named, "why": "AGENT_MODEL in .env names it.", "at": None}
    return {"model": known[0] if known else "", "why": "It is the first in the list.", "at": None}


def choose(model_id: str, why: str, at: float) -> dict[str, Any]:
    """Make a model the default for new conversations.

    Args:
        model_id: The model's id.
        why: The reason, for people to read.
        at: When it was chosen, in seconds since 1970.

    Returns:
        The choice, as ``default`` returns it from now on.
    """
    choice = {"model": find(model_id).id, "why": why, "at": at}
    path = _choice_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    draft = path.with_suffix(".new")
    draft.write_text(json.dumps(choice), encoding="utf-8")
    draft.replace(path)  # in one move, so a reader never sees half of it
    return choice


def helper() -> Model:
    """Choose the model that answers the application's own small questions: the first in the list.

    Returns:
        The model.

    Raises:
        ConnectionError: No model is switched on.
    """
    if not (listed_now := offered()):
        raise ConnectionError("no model is switched on")
    return listed_now[0]


async def serving(wanted: Sequence[Model]) -> list[Model]:
    """Ask the models' servers what they have. Each server is asked once.

    Args:
        wanted: The models, as they are in the list.

    Returns:
        The same models, with whether the server answers and how much each can read, when the server says so.
    """
    servers = {model.url: model for model in wanted}
    lists = dict(zip(servers, await asyncio.gather(*map(catalogue, servers.values())), strict=True))
    found = []
    for model in wanted:
        entries = lists[model.url]
        entry = next((one for one in entries or [] if one["id"].removeprefix("models/") == model.served), {})
        says = entry.get("max_model_len") or entry.get("context_window") or entry.get("context_length")
        found.append(replace(model, up=entries is not None, reads=model.reads or says))
    return found


async def catalogue(model: Model) -> list[dict[str, Any]] | None:
    """Ask a model's server for its list of models. One on another computer is asked every few minutes only.

    Args:
        model: Any model of that server.

    Returns:
        The list, or None when the server does not answer.
    """
    at, entries = _catalogues.get(model.url, (0.0, None))
    if entries is not None and time.monotonic() - at < REMEMBERED_SECONDS:
        return entries
    try:
        async with httpx.AsyncClient(headers=model.headers, timeout=5) as http:
            entries = list((await http.get(f"{model.url}/models")).raise_for_status().json()["data"])
    except (httpx.HTTPError, ValueError, KeyError):
        return None
    if not model.provider.local:
        _catalogues[model.url] = time.monotonic(), entries
    return entries


_catalogues: dict[str, tuple[float, list[dict[str, Any]] | None]] = {}
"""What the servers on other computers said they have, by address, and when."""


async def ask(model: Model, prompt: str, data: str, shape: dict[str, Any]) -> dict[str, Any]:
    """Ask a model one question. It can only answer in the given shape.

    Args:
        model: The model.
        prompt: What it should do.
        data: What it should read.
        shape: The JSON schema of the answer.

    Returns:
        The answer.

    Raises:
        ConnectionError: The model is switched off.
        ValueError: The answer is not in the shape.
    """
    if shared.MODEL_DOWN.exists():
        raise ConnectionError("the model is switched off")
    body = {
        "temperature": 0,
        "max_tokens": 400,
        "messages": [{"role": "system", "content": prompt}, {"role": "user", "content": data}],
        "chat_template_kwargs": {"enable_thinking": False},
        "response_format": {"type": "json_schema", "json_schema": {"name": "answer", "schema": shape}},
    }
    async with httpx.AsyncClient(headers=model.headers, timeout=25) as http:
        reply = await http.post(f"{model.url}/chat/completions", json=model.prepared(body))
    answer = json.loads(reply.raise_for_status().json()["choices"][0]["message"]["content"])
    if not isinstance(answer, dict) or set(answer) != set(shape["properties"]):
        raise ValueError("the model's answer is not in the shape it was asked for")
    return answer


def _choice_file() -> Path:
    """Find the file with the choice. Tests move the state folder, so it is looked up each time."""
    return shared.STATE_DIR / "default-model.json"
