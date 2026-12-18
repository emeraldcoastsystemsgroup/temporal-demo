"""The products of ``products.toml``: where each one is, how to sign in, and what it can do.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json
import time
import tomllib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

import httpx

from blocks.settings import ROOT, setting

from .describe import Operation, read

STATE = Path(__file__).parent / "state"
FRESH_SECONDS = 86_400
"""How long a description that was read counts as current."""


@dataclass
class Product:
    """One product."""

    id: str
    name: str
    about: str
    description: str
    sign_in: str
    url: str = ""
    key_file: str = ""
    _operations: dict[str, Operation] = field(default_factory=dict, repr=False)
    _read_at: float = 0.0

    @property
    def address(self) -> str:
        """Where it is. Empty when nobody has said it."""
        return setting(f"{self.prefix}_URL", self.url).rstrip("/")

    @property
    def key(self) -> str:
        """What signs in. Empty when there is none."""
        path = ROOT / self.key_file
        return setting(f"{self.prefix}_KEY") or (path.read_text().strip() if self.key_file and path.is_file() else "")

    @property
    def is_connected(self) -> bool:
        """Whether it can be called."""
        return bool(self.address and self.key)

    @property
    def prefix(self) -> str:
        """What its settings begin with."""
        return self.id.upper().replace("-", "_")

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[httpx.AsyncClient]:
        """Open a connection that is signed in.

        Yields:
            The connection.
        """
        headers = {"Authorization": self.sign_in.format(key=self.key)} if self.key else {}
        async with httpx.AsyncClient(base_url=self.address, headers=headers, timeout=15) as http:
            yield http

    async def operations(self) -> dict[str, Operation]:
        """Read what it can do, from its own description. A copy is kept, so it is there when the product is not.

        Returns:
            The operations, by name.

        Raises:
            httpx.HTTPError: The description cannot be read, and there is no copy.
        """
        kept = STATE / f"{self.id}.json"
        if not self._operations and kept.is_file():
            self._read_at = kept.stat().st_mtime
            self._operations = read(json.loads(kept.read_text(encoding="utf-8")))
        if time.time() - self._read_at > FRESH_SECONDS:
            try:
                await self._renew(kept)
            except httpx.HTTPError:
                if not self._operations:
                    raise
        return self._operations

    async def _renew(self, kept: Path) -> None:
        """Read the description again, and keep a copy."""
        async with httpx.AsyncClient(timeout=60, follow_redirects=True) as http:
            answer = (await http.get(urljoin(f"{self.address}/", self.description))).raise_for_status()
        description = await asyncio.to_thread(json.loads, answer.content)  # GitHub's is 15 MB
        self._operations, self._read_at = read(description), time.time()
        STATE.mkdir(parents=True, exist_ok=True)
        kept.write_bytes(answer.content)

    async def call(self, name: str, *, body: Any = None, **arguments: Any) -> Any:
        """Carry out one operation, outside a workflow: for setting things up and for looking.

        Args:
            name: The operation.
            body: What to send.
            **arguments: The values for its path and its query.

        Returns:
            The answer, or None when it is empty.
        """
        path, query = (operation := (await self.operations())[name]).request(arguments)
        async with self.connection() as http:
            answer = await http.request(operation.method, path, params=query, json=body)
        answer.raise_for_status()
        return answer.json() if answer.content else None


@cache
def products() -> dict[str, Product]:
    """Read ``products.toml``.

    Returns:
        The products, by their short names.
    """
    listed: dict[str, dict[str, Any]] = tomllib.loads((Path(__file__).parent / "products.toml").read_text("utf-8"))
    return {name: Product(id=name, **entry) for name, entry in listed.items()}
