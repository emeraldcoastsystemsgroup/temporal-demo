"""Reads a product's description of its own API (OpenAPI 3, or its older form Swagger 2).

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote, urlsplit

METHODS = ("get", "head", "put", "delete", "post", "patch")

REPEATABLE = {"GET", "HEAD", "PUT", "DELETE"}
"""The methods that do the same when a request arrives twice (RFC 9110, section 9.2.2)."""


@dataclass(frozen=True)
class Operation:
    """One thing a product can do."""

    name: str
    method: str
    path: str
    about: str
    query: tuple[str, ...]
    has_body: bool

    @property
    def repeatable(self) -> bool:
        """Whether the request may be sent again when nobody knows if it arrived."""
        return self.method in REPEATABLE

    @property
    def places(self) -> tuple[str, ...]:
        """The names that have to be filled in in the path."""
        return tuple(re.findall(r"{([^}]+)}", self.path))

    def request(self, arguments: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        """Put the arguments where they belong.

        Args:
            arguments: The values, by their names.

        Returns:
            The path, and what goes into the query.

        Raises:
            ValueError: One is missing, or the operation does not know it.
        """
        missing = [name for name in self.places if name not in arguments]
        unknown = sorted(arguments.keys() - {*self.places, *self.query})
        if missing or unknown:
            wrong = [f"needs {', '.join(missing)}"] * bool(missing)
            wrong += [f"does not know {', '.join(unknown)}"] * bool(unknown)
            raise ValueError(f"{self.name} {' and '.join(wrong)}")
        path = self.path
        for name in self.places:
            path = path.replace(f"{{{name}}}", quote(str(arguments[name]), safe=""))
        return path, {name: value for name, value in arguments.items() if name in self.query}


def read(description: dict[str, Any]) -> dict[str, Operation]:
    """List what a product can do.

    Args:
        description: The parsed description.

    Returns:
        The operations, by name.

    Raises:
        ValueError: It is not a description of an API.
    """
    if not isinstance(description.get("paths"), dict) or not ({"openapi", "swagger"} & description.keys()):
        raise ValueError("this is not an OpenAPI or Swagger description")
    base = description.get("basePath") or _path_of(description.get("servers") or [])
    found: dict[str, Operation] = {}
    for path, item in description["paths"].items():
        for method in METHODS:
            if method not in item:
                continue
            entry = item[method]
            takes = [_resolve(description, one) for one in [*item.get("parameters", []), *entry.get("parameters", [])]]
            name = entry.get("operationId") or f"{method} {path}"
            while name in found:  # some descriptions use one name twice
                name += "_"
            found[name] = Operation(
                name=name,
                method=method.upper(),
                path=base.rstrip("/") + path,
                about=" ".join((entry.get("summary") or entry.get("description") or "").split())[:120],
                query=tuple(one["name"] for one in takes if one.get("in") == "query"),
                has_body="requestBody" in entry or any(one.get("in") in ("body", "formData") for one in takes),
            )
    return found


def _path_of(servers: list[dict[str, Any]]) -> str:
    """Find the path that comes before every other one in the first server's address."""
    return urlsplit(servers[0].get("url", "")).path if servers else ""


def _resolve(description: dict[str, Any], entry: dict[str, Any]) -> dict[str, Any]:
    """Follow a reference such as ``#/components/parameters/page`` to what it stands for."""
    for _ in range(5):  # a reference may lead to another one, but not for ever
        if "$ref" not in entry:
            break
        found: Any = description
        for part in entry["$ref"].removeprefix("#/").split("/"):
            found = found.get(part.replace("~1", "/").replace("~0", "~"), {})
        entry = found
    return entry
