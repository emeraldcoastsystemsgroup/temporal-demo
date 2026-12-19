"""The small world the agent's tools run in, made with bubblewrap.

The model writes and runs programs of its own choosing. So every tool that works in the workspace runs in a sandbox:
the system's programs read-only, the conversation's own workspace as ``/work`` (and as ``/tmp``), no network and none
of your files. Nothing in it can reach the model's keys, the order system or Temporal. A sandbox lives for one tool
call, and dies with the worker that started it.

``box/files.py`` reads, writes and lists the files in there.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import contextlib
import shutil
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

BOX = Path(__file__).parent / "box"
"""What every sandbox has in /opt."""

RULES = BOX / "AGENTS.md"
"""What the model is told about its work: the first message of every request."""

FILES = BOX / "files.py"
"""The program that reads, writes and lists files in the sandbox."""

WORK = "/work"
"""Where the workspace is, as the sandbox sees it."""

SYSTEM = ["/etc/alternatives", "/etc/ld.so.cache", "/etc/passwd", "/etc/group", "/etc/nsswitch.conf", "/etc/localtime"]
"""The few system settings programs need to run."""

MOST_OUTPUT = 16 * 1024 * 1024
"""The most bytes of output a tool may print. A program that prints more is stopped."""

RESTRICTED = Path("/proc/sys/kernel/apparmor_restrict_unprivileged_userns")
"""Ubuntu's switch (on from 24.04) that stops programs without an AppArmor profile from making a sandbox."""

ALLOW = 'docs/AGENT.md, section "Let bubblewrap make its sandbox"'
"""Where the steps to allow it are written."""


def problem() -> str:
    """Try to make a sandbox that does nothing, and say why it failed.

    Bubblewrap can be installed and still be stopped by the system, so only making one proves that it works.

    Returns:
        Why the chat cannot run here, in words, or an empty text when a sandbox can be made.
    """
    if sys.platform != "linux":
        return "The agent's sandbox needs Linux."
    if shutil.which("bwrap") is None:
        return "The agent's sandbox needs bubblewrap: sudo apt install bubblewrap"
    try:
        tried = subprocess.run(
            ["bwrap", "--unshare-all", "--ro-bind", "/", "/", "true"], capture_output=True, text=True, timeout=10
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return f"bubblewrap did not start: {error}"
    if tried.returncode == 0:
        return ""
    said = tried.stderr.strip() or f"exit code {tried.returncode}"
    if RESTRICTED.exists() and RESTRICTED.read_text().strip() == "1":
        return (
            f"The system does not let bubblewrap make a sandbox ({said}): kernel.apparmor_restrict_unprivileged_userns "
            f"is 1, and bubblewrap has no AppArmor profile that allows it. See {ALLOW}."
        )
    return f"bubblewrap cannot make a sandbox here: {said}"


def available() -> bool:
    """Whether this computer can make a sandbox: one was made just now."""
    return not problem()


def command(workspace: Path, argv: Sequence[str]) -> list[str]:
    """Build the command that runs a program in a sandbox of its own.

    Args:
        workspace: The conversation's workspace. The program sees it as ``/work`` and ``/tmp``, and nothing else that
            it may change.
        argv: The program and its arguments, as the sandbox sees them.

    Returns:
        The command, for ``asyncio.create_subprocess_exec``.
    """
    words = ["bwrap", "--unshare-all", "--die-with-parent", "--new-session", "--clearenv"]
    words += ["--ro-bind", "/usr", "/usr", "--proc", "/proc", "--dev", "/dev"]
    for name in ("bin", "lib", "sbin", "lib64"):
        if Path("/", name).exists():
            words += ["--symlink", f"usr/{name}", f"/{name}"]
    for path in SYSTEM:
        words += ["--ro-bind-try", path, path]
    words += ["--bind", str(workspace), WORK, "--bind", str(workspace), "/tmp"]
    words += ["--ro-bind", str(FILES), "/opt/files.py"]
    for name, value in {"HOME": WORK, "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8", "TMPDIR": "/tmp"}.items():
        words += ["--setenv", name, value]
    return [*words, "--remount-ro", "/", "--chdir", WORK, *argv]


async def run(workspace: Path, argv: Sequence[str], seconds: float, given: bytes = b"") -> tuple[int, str]:
    """Run a program in a sandbox, and collect what it prints.

    A cancel, a time limit or too much output stops it at once, with everything it started.

    Args:
        workspace: The conversation's workspace.
        argv: The program and its arguments.
        seconds: How long it may take.
        given: What it reads from its standard input.

    Returns:
        Its exit code, and what it printed on its standard output and its standard error, together.
    """
    workspace.mkdir(parents=True, exist_ok=True)
    process = await asyncio.create_subprocess_exec(
        *command(workspace, argv),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    assert process.stdin is not None and process.stdout is not None
    printed = bytearray()
    try:
        process.stdin.write(given)
        with contextlib.suppress(OSError):
            await process.stdin.drain()
        process.stdin.close()
        async with asyncio.timeout(seconds):
            while chunk := await process.stdout.read(65536):
                printed += chunk
                if len(printed) > MOST_OUTPUT:
                    process.kill()
                    printed += f"\n(stopped: it printed more than {MOST_OUTPUT // 1_048_576} MB)".encode()
                    break
            code = await process.wait()
    except TimeoutError:
        printed += f"\n(stopped after {seconds:g} s)".encode()
        code = 124
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    return code, printed.decode(errors="replace")
