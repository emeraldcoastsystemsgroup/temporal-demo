"""Large values kept beside Temporal, and a reference to each in the history: the claim check.

Temporal stores at most 2 MB in one value, and a conversation's context only grows. So the context, and every tool's
output that is longer than a preview, is written here, and the workflow and its activities pass a ``BlobRef`` with a
short preview instead. A value's name is its SHA-256, so the same value is kept once, a reference never points at a
value that changed, and a value read back is checked against its name.

The files are ``STATE_DIR/blobs/<scope>/<sha256>``, one folder for each conversation. ``key_epoch`` is 0: the agent's
values are not encrypted yet. ``handles`` keeps sealed values with the same store, in a folder of its own and under the
epoch of the key that sealed them (``python/handles/sealed.py``).

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from pathlib import Path
from typing import Any

from . import shared
from .shared import PREVIEW, BlobRef

SCOPE = re.compile(r"\A[A-Za-z0-9_-]{1,80}\Z")
"""What a scope may be called: it becomes the name of a folder."""

EPOCH = 0
"""The key epoch new values are written with. 0: in the clear."""


class BlobError(LookupError):
    """A value that is not there, or not the one its reference names."""


def put(data: bytes, scope: str, *, epoch: int = EPOCH, folder: Path | None = None) -> BlobRef:
    """Keep a value, once.

    Args:
        data: The value, as it is to be kept: in the clear, or already sealed.
        scope: The conversation it belongs to.
        epoch: The key epoch it is sealed with. 0: in the clear.
        folder: The folder that holds ``blobs/``. None for the agent's own, ``STATE_DIR``.

    Returns:
        The reference to it.

    Raises:
        ValueError: The scope cannot be the name of a folder.
    """
    cid = hashlib.sha256(data).hexdigest()
    path = _path(BlobRef(cid, epoch, scope), folder)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        draft = path.with_name(f".{cid}.{os.getpid()}")
        draft.write_bytes(data)
        draft.replace(path)  # in one move, so a reader never sees half of it
    return BlobRef(cid, epoch, scope)


def get(ref: BlobRef, *, folder: Path | None = None) -> bytes:
    """Read a value back, and check that it is the one the reference names.

    Args:
        ref: The reference.
        folder: The folder that holds ``blobs/``. None for the agent's own, ``STATE_DIR``.

    Returns:
        The value, as it was kept.

    Raises:
        BlobError: It is not there, or it is another one.
    """
    try:
        data = _path(ref, folder).read_bytes()
    except OSError as error:
        raise BlobError(f"the value {ref.cid[:12]} of {ref.scope} is not kept here any more") from error
    if hashlib.sha256(data).hexdigest() != ref.cid:
        raise BlobError(f"the value {ref.cid[:12]} of {ref.scope} was changed after it was written")
    return data


def put_json(value: Any, scope: str) -> BlobRef:
    """Keep a value as JSON.

    Args:
        value: Anything ``json.dumps`` writes.
        scope: The conversation it belongs to.

    Returns:
        The reference to it.
    """
    return put(json.dumps(value, ensure_ascii=False).encode(), scope)


def get_json(ref: BlobRef) -> Any:
    """Read a value that ``put_json`` kept.

    Args:
        ref: The reference.

    Returns:
        The value.
    """
    return json.loads(get(ref))


def keep(text: str, scope: str) -> tuple[str, BlobRef | None]:
    """Make a text small enough for the history: a short one as it is, a long one as its beginning and a reference.

    Args:
        text: The text.
        scope: The conversation it belongs to.

    Returns:
        The preview, and the reference to all of it, or None when the text is short.
    """
    if len(text) <= PREVIEW:
        return text, None
    return text[:PREVIEW], put(text.encode(), scope)


def whole(preview: str, ref: BlobRef | None) -> str:
    """Read the text that ``keep`` made small again.

    Args:
        preview: The preview.
        ref: The reference to all of it, or None.

    Returns:
        All of the text.
    """
    return get(ref).decode() if ref else preview


def _path(ref: BlobRef, folder: Path | None = None) -> Path:
    """Find a value's file, in ``folder`` or the agent's own.

    Raises:
        ValueError: The scope or the name cannot be part of a path.
    """
    if not SCOPE.match(ref.scope) or not re.fullmatch(r"[0-9a-f]{64}", ref.cid):
        raise ValueError(f"{ref.scope}/{ref.cid} is not a value's name")
    return (folder or shared.STATE_DIR) / "blobs" / ref.scope / ref.cid
