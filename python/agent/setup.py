"""Set up a provider of models from the page, the way Cline does: choose it, fill in its fields, choose a model, try it.

Which fields a provider has comes from Cline's library, so a new provider there needs no code here. What a person fills
in goes into ``.env``, where every part of this project reads it. A key goes in and never comes out again: the page
only hears that there is one.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import contextlib
import json
import time
from dataclasses import dataclass
from typing import Any

import httpx

from blocks.settings import listed, save, setting

from . import library, models
from .models import CALLED, Model, Provider

KEY_FIELD = {"path": "apiKey", "label": "API Key", "type": "password", "secret": True}
ADDRESS_FIELD = {"path": "baseUrl", "label": "Base URL", "type": "url"}

DIRECT_FIELDS = ("apiKey", "baseUrl")
"""What a provider that is called directly needs. The library's other fields are for its own calls."""

BUSY = (408, 429, 500, 502, 503, 504, 529)
"""Answers of a provider that knows the key and the model, and has no time now."""

LONGEST_TRY = 60
"""A model that has not answered one word after this many seconds cannot be used."""


class RefusedError(ValueError):
    """What a person filled in cannot be used. The message says why."""


@dataclass
class Tried:
    """One small call to a model."""

    works: bool
    says: str
    """What came of it, for the person who pressed the button."""


def providers() -> list[dict[str, Any]]:
    """List every provider for the page's list.

    Returns:
        For each one its id, its name, whether many people use it, and how many of its models are switched on.
    """
    return [
        {
            "id": provider.id,
            "name": provider.label,
            "popular": bool(provider.known.get("popular")) or provider.local,
            "local": provider.local,
            "in_use": len(listed(provider.name_of("MODELS"))),
        }
        for provider in models.providers()
    ]


async def provider(provider_id: str) -> dict[str, Any]:
    """Describe one provider: the fields to fill in, what is in them now, and its models.

    Args:
        provider_id: The provider's id.

    Returns:
        The description. A secret field says only whether it is filled in.

    Raises:
        LookupError: There is no such provider.
    """
    found = find(provider_id)
    known = found.known
    return {
        "id": found.id,
        "name": found.label,
        "about": known.get("about", ""),
        "docs": known.get("docs", ""),
        "local": found.local,
        "called": "Cline's library" if found.through_library else "this project's gateway, directly",
        "fields": [_filled(found, entry) for entry in _fields(found)],
        "models": await _models(found),
        "suggested": known.get("default_model", ""),
        "in_use": [_in_use(found.model(entry)) for entry in listed(found.name_of("MODELS"))],
    }


def find(provider_id: str) -> Provider:
    """Find a provider by its id.

    Args:
        provider_id: The provider's id.

    Returns:
        The provider.

    Raises:
        LookupError: There is no such provider.
    """
    found = next((one for one in models.providers() if one.id == provider_id), None)
    if found is None:
        raise LookupError(f"there is no provider {provider_id}")
    return found


def fill_in(provider_id: str, values: dict[str, Any]) -> None:
    """Keep what a person filled in.

    Args:
        provider_id: The provider's id.
        values: The new values by the field's path. A field that is not in it stays as it is.

    Raises:
        LookupError: There is no such provider.
        RefusedError: A value cannot be used.
    """
    found = find(provider_id)
    fields = {entry["path"]: entry for entry in _fields(found)}
    if unknown := set(values) - set(fields):
        raise RefusedError(f"{found.label} has no field {', '.join(sorted(unknown))}")
    new = {_setting(found, path): _checked(fields[path], value) for path, value in values.items()}
    key, address = (_setting(found, path) for path in DIRECT_FIELDS)
    if new.get(address, setting(address)) != setting(address) and setting(key) and not new.get(key):
        raise RefusedError("Type the key again. A saved key is not sent to an address it was not saved with.")
    save(new)


async def use(provider_id: str, served: str, label: str = "") -> Tried:
    """Try a model with one small call, and offer it on the pages when it answers.

    Args:
        provider_id: The provider's id.
        served: The name the provider knows the model by.
        label: What people call it. Empty for a short form of that name.

    Returns:
        What came of the call. A model whose provider is only busy is offered too.

    Raises:
        LookupError: There is no such provider.
        RefusedError: No model was chosen.
    """
    found = find(provider_id)
    served, label = served.strip(), label.replace(",", "").strip()
    if not served or "," in served:
        raise RefusedError("Choose a model.")
    entry = f"{served}{CALLED}{label}" if label and label != served else served
    tried = await _try(found.model(entry))
    if tried.works:
        name = found.name_of("MODELS")
        others = [one for one in listed(name) if one.partition(CALLED)[0] != served]
        save({name: ", ".join([*others, entry])})
    return tried


def drop(model_id: str) -> None:
    """Take a model off the pages' lists. The provider's settings stay.

    Args:
        model_id: The model's id.

    Raises:
        LookupError: It is not switched on.
    """
    model = models.find(model_id)
    name = model.provider.name_of("MODELS")
    save({name: ", ".join(one for one in listed(name) if one.partition(CALLED)[0] != model.served)})


# ------------------------------------------------------------------------------------------------ helpers


def _fields(found: Provider) -> list[dict[str, Any]]:
    """List the fields of a provider's settings. One on this computer may go without a key."""
    fields: list[dict[str, Any]] = found.known.get("fields") or [KEY_FIELD, ADDRESS_FIELD]
    if not found.through_library:
        fields = [entry for entry in fields if entry["path"] in DIRECT_FIELDS]
    return fields


def _setting(found: Provider, path: str) -> str:
    """Name the setting that holds a field."""
    return library.field_setting(found.id, path)


def _filled(found: Provider, entry: dict[str, Any]) -> dict[str, Any]:
    """Describe a field and what is in it. A secret stays here."""
    value = setting(_setting(found, entry["path"]))
    filled = {**entry, "value": "" if entry.get("secret") else value or entry.get("defaultValue", "")}
    if entry["path"] == "baseUrl":
        filled["placeholder"] = found.known.get("address") if found.through_library else found.url
    return {**filled, "saved": bool(value), "setting": _setting(found, entry["path"])}


def _checked(entry: dict[str, Any], value: Any) -> str:
    """Check one value that a person filled in, and write it as text."""
    text = str(value).strip() if not isinstance(value, bool) else str(value).lower()
    if any(sign in text for sign in "\r\n\0'\\"):  # .env has no way to write them that every reader understands
        raise RefusedError(f"{entry['label']} has to be one line, without ' and \\.")
    if text and entry["type"] == "url" and httpx.URL(text).scheme not in ("http", "https"):
        raise RefusedError(f"{entry['label']} has to begin with https:// or http://.")
    options = [option["value"] for option in entry.get("options", [])]
    if text and options and text not in options:
        raise RefusedError(f"{entry['label']} has to be one of {', '.join(options)}.")
    return text


async def _models(found: Provider) -> list[dict[str, Any]]:
    """List a provider's models: what it says it has, with what the library knows about each, else the library's."""
    known = {entry["id"]: entry for entry in found.known.get("models", [])}
    ready = not found.key or bool(setting(found.name_of("API_KEY")))
    served = await models.catalogue(found.model("any")) if ready else None
    names = [entry["id"].removeprefix("models/") for entry in served or []]
    return [known.get(name, {"id": name, "name": name}) for name in names or known]


def _in_use(model: Model) -> dict[str, str]:
    """Describe a model that is switched on."""
    return {"id": model.id, "label": model.label, "served": model.served}


async def _try(model: Model) -> Tried:
    """Ask a model for one word, and say what came of it."""
    body = {"model": model.served, "max_tokens": 64, "messages": [{"role": "user", "content": "Say hello."}]}
    began = time.monotonic()
    try:
        async with httpx.AsyncClient(headers=model.headers, timeout=LONGEST_TRY) as http:
            answer = await http.post(f"{model.url}/chat/completions", json=body)
    except httpx.HTTPError as error:
        return Tried(False, f"Nobody answered at {httpx.URL(model.url).host}: {error or type(error).__name__}")
    if answer.status_code in BUSY:
        return Tried(True, f"It is in the list. Its provider is busy now: {_reason(answer)}")
    if answer.is_error:
        return Tried(False, f"It was refused (HTTP {answer.status_code}): {_reason(answer)}")
    usage = answer.json().get("usage") or {}
    read, written = usage.get("prompt_tokens") or 0, usage.get("completion_tokens") or 0
    says = f"It answered in {time.monotonic() - began:.1f} s, with {read} tokens read and {written} written"
    if model.price and any(model.price):
        says += f", for ${(read * model.price[0] + written * model.price[1]) / 1e6:.6f}"
    return Tried(True, f"{says}. It is in the list.")


def _reason(answer: httpx.Response) -> str:
    """Read why a provider refused. Each one wraps it differently."""
    said: Any = None
    with contextlib.suppress(ValueError):
        said = answer.json()
    said = said[0] if isinstance(said, list) and said else said
    error = said.get("error", said) if isinstance(said, dict) else said
    text = error.get("message") if isinstance(error, dict) else error
    return str(text if isinstance(text, str) else json.dumps(text) if text else answer.text or "no reason given")[:400]
