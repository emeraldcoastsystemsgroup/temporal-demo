"""The small world a harness lives in, made with bubblewrap.

The agent writes and runs programs of its own choosing. So its harness gets the system's programs read-only, the
workspaces it may use, a home of its own, no network, and none of your files. Its only way out is the socket of
``gateway.py``.

The files in ``python/agent/box/`` are put into every one of these worlds.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

BOX = Path(__file__).parent / "box"
"""What every sandbox has in /opt: the program that joins its ports to sockets, the agent's shell, ``shop``."""

RULES = BOX / "AGENTS.md"
"""What every agent is told about its work, whichever harness it has."""

HOME, WORK, RUN = "/agent", "/work", "/run/agent"
"""Where the harness's own data, the workspaces and the sockets are, as the sandbox sees them."""

GATEWAY = "http://127.0.0.1:8000"
"""The address of the gateway in there. ``box/sandboxed.py`` joins it to the socket."""

SYSTEM = ["/etc/alternatives", "/etc/ld.so.cache", "/etc/passwd", "/etc/group", "/etc/nsswitch.conf", "/etc/localtime"]
"""The few system settings programs need to run."""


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


def sandboxed(
    command: Sequence[str],
    program: Path,
    writable: Mapping[Path, str],
    files: Mapping[Path, str],
    variables: Mapping[str, str],
    start: str = WORK,
) -> list[str]:
    """Build the command that starts a harness in a sandbox of its own.

    Args:
        command: The harness's command and its arguments. The program itself is ``/opt/harness``.
        program: The harness's program on this computer.
        writable: Folders and sockets that it may change, and where it sees each.
        files: Files and folders that it may only read, and where it sees each.
        variables: Its environment. It gets nothing from this one.
        start: The folder it starts in.

    Returns:
        The command, for ``asyncio.create_subprocess_exec``.
    """
    words = ["bwrap", "--unshare-all", "--die-with-parent", "--new-session", "--clearenv"]
    words += ["--ro-bind", "/usr", "/usr", "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"]
    for name in ("bin", "lib", "sbin", "lib64"):
        if Path("/", name).exists():
            words += ["--symlink", f"usr/{name}", f"/{name}"]
    for path in SYSTEM:
        words += ["--ro-bind-try", path, path]
    for source, target in writable.items():
        words += ["--bind", str(source), target]
    everywhere = {BOX / name: f"/opt/{name}" for name in ("sandboxed.py", "shell", "shop")}
    for source, target in {**everywhere, program: "/opt/harness", **files}.items():
        words += ["--ro-bind", str(source), target]
    for name, value in {"HOME": HOME, "PATH": "/opt:/usr/bin:/bin", "LANG": "C.UTF-8", **variables}.items():
        words += ["--setenv", name, value]
    return [*words, "--chdir", start, "/usr/bin/python3", "-I", "/opt/sandboxed.py", *command]
