"""Build ``.env`` from keys you already have: ``python -m tools.make_env --from ~/other-project/.env``.

It looks in each file you name for the keys of the providers in ``python/agent/providers.toml``, asks every provider one
tiny question, and writes down what answered. A provider that refuses stays in the file, switched off, with its reason.
Servers on this computer are found by themselves. No key is ever printed, and only its own provider gets it.

What you have changed in ``.env`` stays, unless you say ``--fresh``. ``--example`` writes ``.env.example`` instead.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass, field
from pathlib import Path

import httpx
from dotenv import dotenv_values

from agent.harnesses import HARNESSES
from agent.models import CALLED, Provider, providers
from agent.shared import OPENCODE_ID
from blocks.settings import ROOT, env_file
from connect.products import products

BUSY = {408, 429, 500, 502, 503, 504, 529}
"""Answers of a server that knows the key and the model, and has no time now."""


HEAD = """# The application's settings. Copy this file to .env, or let this fill one in from keys you already have:
#
#     python -m tools.make_env --from path/to/another/.env
#
# .env is never committed. A variable of the environment wins over it, for one run. Changes count at once, except that
# a running harness has to be restarted to see another list of models.
#
# Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
# Version: 1.0.0

# ---------------------------------------------------------------------------------- when nothing is chosen on the page
"""


@dataclass
class Found:
    """What is known about one provider."""

    provider: Provider
    key: str = ""
    models: list[str] = field(default_factory=list)
    refused: str = ""
    """Why none of its models can be used now."""


def keys(files: list[Path]) -> dict[str, str]:
    """Read the providers' keys from other projects' settings.

    Args:
        files: The files, the one that counts most first.

    Returns:
        The key of each provider that has one, by the provider's id.
    """
    found: dict[str, str] = {}
    for path in files:
        values = dotenv_values(path, interpolate=False)
        for provider in _asked():
            names = [provider.name_of("API_KEY"), *provider.also]
            key = next((value for name in names if (value := (values.get(name) or "").strip())), "")
            if key:
                found.setdefault(provider.id, key)
    return found


async def look(provider: Provider, key: str) -> Found | None:
    """Find out which of a provider's models can be used.

    Args:
        provider: The provider.
        key: Its key, if one was found.

    Returns:
        What was found, or None when there is neither a key nor a server.
    """
    if provider.key and not key:
        return None
    found = Found(provider, key)
    headers = {"Authorization": f"Bearer {key}"} if key else {}
    async with httpx.AsyncClient(headers=headers, timeout=30) as http:
        wanted = list(provider.suggests)
        if provider.local:
            try:
                served = (await http.get(f"{provider.url}/models", timeout=3)).raise_for_status().json()["data"]
            except (httpx.HTTPError, ValueError, KeyError):
                return None
            names = [entry["id"] for entry in served]
            wanted = [entry for entry in wanted if entry.partition(CALLED)[0] in names] or [
                _called(entry["id"], str(entry.get("root", ""))) for entry in served if not provider.suggests
            ]
        answers = await asyncio.gather(*(_try(http, provider, entry.partition(CALLED)[0]) for entry in wanted))
    for entry, status in zip(wanted, answers, strict=True):
        if status == httpx.codes.OK or status in BUSY:
            found.models.append(entry)
        else:
            found.refused = _reason(status)
    return found


async def _try(http: httpx.AsyncClient, provider: Provider, model: str) -> int:
    """Ask a model for one word.

    Args:
        http: A client that knows the provider's key.
        provider: The provider.
        model: The model's name at the provider.

    Returns:
        The HTTP status, or 0 when nobody answered.
    """
    body = {"model": model, "max_tokens": 16, "messages": [{"role": "user", "content": "Say hello."}]}
    try:
        return (await http.post(f"{provider.url}/chat/completions", json=body)).status_code
    except httpx.TimeoutException:
        return httpx.codes.GATEWAY_TIMEOUT
    except httpx.HTTPError:
        return 0


def _called(served: str, origin: str) -> str:
    """Add what people call a model when its server names it otherwise: the last part of where it came from.

    Args:
        served: The name the server uses, such as ``local-model``.
        origin: Where the model came from, such as ``/models/Org/Llama-3.3-70B``.

    Returns:
        The name, with what people call it after it when that differs, such as ``local-model as Llama 3.3 70B``.
    """
    last = origin.rstrip("/").rsplit("/", 1)[-1]
    return f"{served}{CALLED}{last.replace('-', ' ')}" if last and last != served else served


def _asked() -> list[Provider]:
    """List the providers this file asks and describes: those of ``python/agent/providers.toml``."""
    return [provider for provider in providers() if not provider.through_library]


def _reason(status: int) -> str:
    """Say why a provider refused."""
    words = {401: "the key is not valid", 402: "the account needs billing", 403: "the key may not do this"}
    return words.get(status, f"it answered HTTP {status}" if status else "nobody answered")


def write(found: dict[str, Found], kept: dict[str, str]) -> str:
    """Write the settings file.

    Args:
        found: What was found about each provider.
        kept: Values that a person has set already. They win.

    Returns:
        The file's text.
    """
    lines = [
        HEAD.rstrip("\n"),
        f"# The harness: {', '.join(harness.id for harness in HARNESSES)}",
        _line("AGENT_HARNESS", kept.get("AGENT_HARNESS", OPENCODE_ID)),
        "# The model, by its id: a local model's own name, or provider/name. Empty: the first one below",
        _line("AGENT_MODEL", kept.get("AGENT_MODEL", "")),
        "# The models the monthly check compares. Empty: only those on this computer, which cost nothing",
        _line("AGENT_CHECK_MODELS", kept.get("AGENT_CHECK_MODELS", "")),
        "",
        "# " + "-" * 93 + " the harnesses",
        "# Where each program is. Empty: it is looked up on the PATH",
    ]
    for harness in HARNESSES[1:]:
        lines += [f"# {harness.label}: {harness.get}", _line(harness.setting, kept.get(harness.setting, ""))]
    lines += [
        "",
        "# " + "-" * 96 + " the models",
        "# A provider is used when it has models and, where one is needed, a key. Models stand with commas between",
        '# them; "as" says what the pages call one. python/agent/providers.toml has every provider and its address.',
    ]
    for provider in _asked():
        lines += _provider_lines(provider, found.get(provider.id), kept)
    lines += [
        "",
        "# " + "-" * 94 + " the products",
        "# Tickets and workflow tools. docs/INTEGRATIONS.md says what they are for",
    ]
    for product in products().values():
        if not product.key_file:
            lines += ["", f"# {product.name}. Its key is sent as: {product.sign_in}"]
            lines += [_line(name, kept.get(name) or "") for name in (f"{product.prefix}_URL", f"{product.prefix}_KEY")]
    lines += [
        "",
        "# " + "-" * 89 + " the training page",
        "# The Python that trains a language model on the graphics card: one with torch, transformers and peft,",
        "# such as .venv-gpu/bin/python. Empty: the page trains with the small trainer and loads nothing onto the",
        "# card. A model on the card takes memory that other programs there may need: see docs/TRAINING.md",
        _line("TRAINING_PYTHON", kept.get("TRAINING_PYTHON", "")),
        "",
        "# " + "-" * 91 + " workers in Java",
        "# The most memory a Java worker that the pages start may take, as Java writes it. Empty: 384m, which is",
        "# plenty for a worker of this demo and keeps ten of them small beside the model servers",
        _line("JAVA_MEMORY", kept.get("JAVA_MEMORY", "")),
        "",
        "# " + "-" * 90 + " the codec server",
        "# A token that every request to /codec must then carry as Authorization: Bearer <token>, the way",
        "# Temporal's CLI sends it with --codec-auth. Empty: /codec answers this computer, and Temporal's Web UI",
        "# on it, without one. See docs/DEMONSTRATIONS.md",
        _line("CODEC_TOKEN", kept.get("CODEC_TOKEN", "")),
    ]
    written = {line.partition("=")[0] for line in lines if not line.startswith("#")}
    if others := sorted(kept.keys() - written):
        lines += ["", "# Set by hand, or with the form on the chat page", *(_line(name, kept[name]) for name in others)]
    return "\n".join(lines) + "\n"


def _provider_lines(provider: Provider, found: Found | None, kept: dict[str, str]) -> list[str]:
    """Write the settings of one provider."""
    models, key = provider.name_of("MODELS"), provider.name_of("API_KEY")
    note = f": {found.refused}" if found and found.refused and not found.models else ""
    lines = ["", f"# {provider.label}{note}"]
    if provider.key:
        lines.append(_line(key, kept.get(key) or (found.key if found else "")))
    lines.append(_line(models, kept.get(models) or ", ".join(found.models if found else [])))
    names = [provider.name_of("URL"), provider.name_of("READS")]
    lines += [_line(name, kept[name]) for name in names if kept.get(name)]
    if provider.id == "ollama" and found and names[1] not in kept:
        lines.append(_line(names[1], "16384"))
    if provider.id == "custom" and not kept.get(names[0]):
        lines.append(_line(names[0], ""))
    return lines


def _line(name: str, value: str) -> str:
    """Write one setting. Quotes keep spaces and signs as they are."""
    plain = value.replace("_", "").replace("-", "").replace("/", "").replace(".", "").replace(":", "").isalnum()
    return f"{name}={value}" if plain or not value else f"{name}='{value}'"


async def main() -> None:
    """Build the file from the command line, and say what can be used."""
    parser = argparse.ArgumentParser(description="Build .env from keys you already have.")
    parser.add_argument("--from", dest="files", type=Path, action="append", default=[], help="a file with keys")
    parser.add_argument("--fresh", action="store_true", help="keep only the keys of .env, not its other settings")
    parser.add_argument("--example", action="store_true", help="write .env.example, without any key")
    args = parser.parse_args()
    if args.example:
        (ROOT / ".env.example").write_text(write({}, {}), encoding="utf-8")
        print("wrote .env.example")
        return
    missing = [str(path) for path in args.files if not path.expanduser().is_file()]
    if missing:
        parser.error(f"there is no file {', '.join(missing)}")
    path = env_file()
    now = {} if args.fresh else {name: value for name, value in dotenv_values(path).items() if value}
    known = keys([path, *(file.expanduser() for file in args.files)])
    looked = await asyncio.gather(*(look(provider, known.get(provider.id, "")) for provider in _asked()))
    found = {entry.provider.id: entry for entry in looked if entry}
    path.touch(mode=0o600)
    path.chmod(0o600)  # only this computer's user may read it
    path.write_text(write(found, now), encoding="utf-8")
    for entry in found.values():
        print(f"{entry.provider.label:14} {', '.join(entry.models) or 'off: ' + (entry.refused or 'no model named')}")
    print(f"wrote {path}")


if __name__ == "__main__":
    asyncio.run(main())
