"""Cline's own library for model providers: the full list, the settings each one needs, and the code that calls it.

Cline is open source, and keeps everything about model providers in one package, ``@cline/llms``. It comes with the
Cline harness, so nothing more has to be installed. This project uses that package as it is:

    python/agent/cline/catalogue.mjs   prints what it knows, once for each version; kept in ``python/agent/state``
    python/agent/cline/serve.mjs       calls models with it, and offers them over the chat-completions API

``python -m agent.library`` starts the second. The pages start it by themselves.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import functools
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

from blocks.settings import env_file, setting

from . import shared
from .harnesses import find

CODE = Path(__file__).parent / "cline"
PACKAGE = "node_modules/@cline/llms"


def port() -> int:
    """Read where the service listens: ``LIBRARY_PORT``, or 8420."""
    return int(setting("LIBRARY_PORT", "8420"))


def address(provider_id: str) -> str:
    """Give the address under which the service offers one provider's models.

    Args:
        provider_id: The provider's id in the library.

    Returns:
        The address, as the one of a chat-completions server.
    """
    return f"http://127.0.0.1:{port()}/{provider_id}"


def token() -> str:
    """Read the word that callers of the service have to know, and make one the first time.

    The service uses the keys in ``.env``, so not every program on this computer may call it.
    """
    path = shared.STATE_DIR / "library.token"
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        draft = path.with_suffix(f".{os.getpid()}")
        draft.touch(mode=0o600)
        draft.write_text(secrets.token_urlsafe(32), encoding="utf-8")
        try:
            os.link(draft, path)  # fails when another process was first, and then its word counts
        except FileExistsError:
            pass
        finally:
            draft.unlink()
    return path.read_text(encoding="utf-8")


def field_setting(provider_id: str, path: str) -> str:
    """Name the setting that holds a field of a provider. ``serve.mjs`` has the same rule.

    Args:
        provider_id: The provider's id, such as ``bedrock``.
        path: The field, as the library calls it, such as ``aws.accessKey``.

    Returns:
        The setting's name, such as ``BEDROCK_AWS_ACCESS_KEY``.
    """
    field = "url" if path == "baseUrl" else re.sub(r"([a-z])([A-Z])", r"\1_\2", path)
    return re.sub(r"[^A-Za-z0-9]", "_", f"{provider_id}_{field}").upper()


def folder() -> Path | None:
    """Find the library: inside the Cline harness, or next to it, wherever npm has put it.

    Returns:
        The package's folder, or None when Cline or Node.js is not installed.
    """
    program = find("cline").program
    if program is None or shutil.which("node") is None:
        return None
    return next((path for parent in program.parents if (path := parent / PACKAGE).is_dir()), None)


def catalogue() -> dict[str, dict[str, Any]]:
    """Read every provider the library knows, by its id.

    Returns:
        For each one its ``name``, the ``fields`` of its settings, its ``models`` and more; see ``catalogue.mjs``.
        Empty without the library.
    """
    found = folder()
    return _catalogue(found) if found else {}


@functools.cache
def _catalogue(found: Path) -> dict[str, dict[str, Any]]:
    """Read the list of one copy of the library, and have it printed when its version is new."""
    version = json.loads((found / "package.json").read_text(encoding="utf-8"))["version"]
    path = shared.STATE_DIR / f"library-{version}.json"
    if not path.exists():
        printed = subprocess.run(
            ["node", str(CODE / "catalogue.mjs"), str(found)], capture_output=True, text=True, check=False, timeout=60
        )
        if printed.returncode:
            print(f"the list of providers could not be read: {printed.stderr.strip()[-300:]}", file=sys.stderr)
            return {}
        path.parent.mkdir(parents=True, exist_ok=True)
        draft = path.with_suffix(f".{os.getpid()}")
        draft.write_text(printed.stdout, encoding="utf-8")
        draft.replace(path)
    return {entry["id"]: entry for entry in json.loads(path.read_text(encoding="utf-8"))}


def main() -> None:
    """Become the service."""
    found = folder()
    if found is None:
        sys.exit(f"The model library comes with Cline, and needs Node.js: {find('cline').get}")
    environment = {
        **os.environ,
        "LIBRARY": str(found),
        "LIBRARY_PORT": str(port()),
        "LIBRARY_TOKEN": token(),
        "SETTINGS_FILE": str(env_file()),
    }
    os.execvpe("node", ["node", str(CODE / "serve.mjs")], environment)


if __name__ == "__main__":
    main()
