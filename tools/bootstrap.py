"""Prepare a Linux checkout with pinned dependencies and a checksum-verified Temporal CLI.

It reports what the computer lacks before it changes anything, and can be run again at any time.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import hashlib
import io
import platform
import shutil
import subprocess
import sys
import tarfile
import urllib.request
import venv
from pathlib import Path

from agent import sandbox

ROOT = Path(__file__).resolve().parent.parent
CLI_VERSION = "1.10.2"
CLI_BUILDS = {
    "aarch64": ("arm64", "f56b84b9df7c2cccd066e6e6bced63692b15783b7876b456410cc3d7974fbcc3"),
    "x86_64": ("amd64", "83393382bc386e64e6b18fd62e2f145662e38a130b075c9c71c4ff65eacf7894"),
}

MOVED = (
    "agent",
    "batch",
    "blocks",
    "business",
    "busy",
    "connect",
    "live",
    "n8n",
    "payroll",
    "pipeline",
    "purchase",
    "releases",
    "reports",
    "script",
    "tickets",
    "tour",
    "training",
)
"""The packages that were at the top of the repository before they moved into ``python/``."""

REBUILT = (
    "training/typescript/node_modules",
    "training/typescript/lib",
    "training/java/build",
    "training/java/.gradle",
)
"""What a build made at the old places. The same build makes it again in ``typescript/`` and ``java/``."""


def run(*command: str) -> None:
    """Run a setup command in this checkout, forwarding its output.

    Args:
        command: The executable and its arguments.
    """
    subprocess.run(command, cwd=ROOT, check=True)


def preflight(docker: bool = True) -> None:
    """Check the host before changing anything or downloading dependencies.

    Args:
        docker: Whether Docker is needed. The checks (``bin/check``) run without it.

    Raises:
        RuntimeError: A required host feature is missing.
    """
    if sys.version_info < (3, 12):  # noqa: UP036 - setup also runs outside the project's supported interpreter
        raise RuntimeError("Python 3.12 or later is required; set DEMO_PYTHON to its executable.")
    if sys.platform != "linux" or platform.machine() not in CLI_BUILDS:
        raise RuntimeError("The full demo requires Linux ARM64 or x86-64; use a Linux machine or WSL2 with Docker.")
    needed = ("docker", "curl", "openssl", "setsid") if docker else ("curl",)
    missing = [name for name in needed if shutil.which(name) is None]
    if missing:
        raise RuntimeError(f"Install these host tools first: {', '.join(missing)}.")
    if not docker:
        return
    for arguments in (("compose", "version"), ("info", "--format", "{{.ServerVersion}}")):
        result = subprocess.run(["docker", *arguments], capture_output=True, text=True, timeout=20)
        if result.returncode:
            raise RuntimeError(
                "Docker Engine and Compose v2 must be running and usable by your user: "
                "sudo usermod -aG docker $USER, then sign out and in again."
            )


def dependency_stamp(development: bool) -> str:
    """Hash the dependency inputs to avoid reinstalling on every launch.

    Args:
        development: Include the developer tools in the setup.

    Returns:
        A digest of the lock files, package metadata and interpreter version.
    """
    names = ["pyproject.toml", "requirements.txt"]
    if development:
        names.append("requirements-dev.txt")
    digest = hashlib.sha256(str(sys.version_info[:2]).encode())
    for name in names:
        digest.update((ROOT / name).read_bytes())
    return digest.hexdigest()


def usable(environment: Path) -> bool:
    """Tell whether a virtual environment is complete: its Python runs and has pip.

    A first try without ``python3-venv`` leaves a folder with a Python and no pip; it has to be made again.

    Args:
        environment: The environment's folder.

    Returns:
        True when its pip answers.
    """
    python = environment / "bin" / "python"
    if not python.exists():
        return False
    try:
        result = subprocess.run([str(python), "-m", "pip", "--version"], capture_output=True, timeout=60)
    except (OSError, subprocess.SubprocessError):
        return False
    return result.returncode == 0


def make_environment(environment: Path) -> None:
    """Make the virtual environment again, from nothing.

    Args:
        environment: The environment's folder. What is in it is removed first.

    Raises:
        RuntimeError: Python cannot make one with pip, because ``python3-venv`` is missing.
    """
    shutil.rmtree(environment, ignore_errors=True)
    print("Creating .venv.", flush=True)
    try:
        venv.EnvBuilder(with_pip=True).create(environment)
    except (OSError, subprocess.SubprocessError) as error:
        shutil.rmtree(environment, ignore_errors=True)
        raise RuntimeError(
            f"Python could not make .venv with pip ({error}). Install python3-venv "
            "(sudo apt install python3-venv) and run this again."
        ) from None


def dependencies(development: bool) -> Path:
    """Install the locked libraries into the checkout's own virtual environment.

    Args:
        development: Also install the test, format and type-check tools.

    Returns:
        The environment's Python executable.
    """
    environment = ROOT / ".venv"
    python = environment / "bin" / "python"
    if not usable(environment):
        make_environment(environment)
    stamp = environment / (".demo-dev-ready" if development else ".demo-ready")
    wanted = dependency_stamp(development)
    if not stamp.exists() or stamp.read_text() != wanted:
        lock = "requirements-dev.txt" if development else "requirements.txt"
        run(str(python), "-m", "pip", "install", "-r", lock)
        run(str(python), "-m", "pip", "install", "--no-deps", "--no-build-isolation", "-e", ".")
        stamp.write_text(wanted)
        if development:
            (environment / ".demo-ready").write_text(dependency_stamp(False))
    return python


def install_archive(archive: bytes, checksum: str, name: str, destination: Path) -> None:
    """Verify an archive and copy only its named executable, without extracting paths.

    Args:
        archive: The downloaded tar archive.
        checksum: Its published SHA-256 digest, pinned in this source.
        name: The executable member to read.
        destination: Where to install it atomically.

    Raises:
        ValueError: The checksum or executable member is wrong.
    """
    if hashlib.sha256(archive).hexdigest() != checksum:
        raise ValueError("The download did not match its pinned checksum; nothing was installed.")
    with tarfile.open(fileobj=io.BytesIO(archive)) as package:
        member = package.getmember(name)
        if not member.isfile():
            raise ValueError("The archive member is not a regular executable.")
        source = package.extractfile(member)
        if source is None:
            raise ValueError("The archive has no executable.")
        temporary = destination.with_suffix(".download")
        try:
            temporary.write_bytes(source.read())
            temporary.chmod(0o755)
            temporary.replace(destination)
        finally:
            temporary.unlink(missing_ok=True)


def temporal_cli() -> None:
    """Install the pinned CLI when it is absent or has a different version."""
    destination = ROOT / "bin" / "temporal"
    if destination.exists():
        result = subprocess.run([str(destination), "--version"], capture_output=True, text=True, timeout=10)
        if result.returncode == 0 and f" {CLI_VERSION} " in f" {result.stdout.strip()} ":
            return
    architecture, checksum = CLI_BUILDS[platform.machine()]
    name = f"temporal_cli_{CLI_VERSION}_linux_{architecture}.tar.gz"
    url = f"https://github.com/temporalio/cli/releases/download/v{CLI_VERSION}/{name}"
    print(f"Downloading Temporal CLI {CLI_VERSION} ({architecture}).", flush=True)
    with urllib.request.urlopen(url, timeout=120) as response:
        install_archive(response.read(), checksum, "temporal", destination)


def chat_harness(python: Path) -> None:
    """Install the chat's harness where a sandbox can be made. A failure is reported, and the rest goes on.

    Args:
        python: The environment's Python executable.
    """
    if why := sandbox.problem():
        print(f"The chat is off: {why} Every other demonstration runs without it.", flush=True)
        return
    if (ROOT / "bin" / "opencode").exists():
        return
    try:
        run(str(python), "-m", "agent.install")
    except (OSError, subprocess.SubprocessError) as error:
        print(f"The chat's harness was not installed ({error}); later: python -m agent.install", flush=True)


def java_programs() -> None:
    """Build the demo's Java programs where this computer can. Without a JDK it says so, and the rest goes on.

    The demo runs in Python without them. With them the pages offer Java in their list of languages. Nothing is
    built while the last build is newer than every file of ``java/``.
    """
    launcher = str(ROOT / "bin" / "java")
    sources = [*(ROOT / "java").glob("*/*.java"), *(ROOT / "java").glob("*.gradle")]
    built = sorted((ROOT / "java" / "build" / "install" / "temporal-demo" / "lib").glob("temporal-demo-*.jar"))
    if not sources or (built and built[-1].stat().st_mtime >= max(source.stat().st_mtime for source in sources)):
        return  # nothing to build, or nothing has changed since the last build
    try:
        can_build = subprocess.run([launcher, "can-build"], cwd=ROOT, capture_output=True, timeout=60).returncode == 0
    except (OSError, subprocess.SubprocessError):
        can_build = False
    if not can_build:
        print("The Java workers are not built: no JDK (17 or newer) is here. Later: ./bin/java build", flush=True)
        return
    print("Building the Java workers.", flush=True)
    try:
        run(launcher, "build")
    except (OSError, subprocess.SubprocessError) as error:
        print(f"The Java workers were not built ({error}); later: ./bin/java build", flush=True)


def bring_along(root: Path = ROOT) -> list[str]:
    """Bring what git does not track from a package's old folder to its new one in ``python/``.

    The packages were at the top of the repository once. A pull moves their files and leaves behind what git ignores:
    a ``state`` folder with a ledger, a key or checkpoints, Python's caches, and what a build made. A folder that is
    left behind also hides the package: Python takes a folder of that name, even an empty one, for it.

    Args:
        root: The checkout.

    Returns:
        One line for each folder that was brought along, and for each that a person has to look at.
    """
    said = []
    for made in REBUILT:
        shutil.rmtree(root / made, ignore_errors=True)
    for name in MOVED:
        old, new = root / name, root / "python" / name
        if not old.is_dir() or not new.is_dir() or (old / "__init__.py").exists():
            continue
        for cache in list(old.rglob("__pycache__")):
            shutil.rmtree(cache, ignore_errors=True)
        state = old / "state"
        for kept in sorted(path for path in state.rglob("*") if not path.is_dir()) if state.is_dir() else []:
            target = new / kept.relative_to(old)
            if not target.exists():
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.move(kept, target)
        for folder in sorted((path for path in old.rglob("*") if path.is_dir()), reverse=True):
            if not any(folder.iterdir()):
                folder.rmdir()
        if any(old.iterdir()):
            said.append(f"{name}/ still holds files. The package is in python/{name}/: move them there or delete them.")
        else:
            old.rmdir()
            said.append(f"Moved what was left in {name}/ to python/{name}/.")
    return said


def main() -> int:
    """Prepare this checkout and return an actionable failure status.

    Returns:
        Zero when setup finished, otherwise one.
    """
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--dev", action="store_true", help="include test and lint tools")
    parser.add_argument("--no-agent", action="store_true", help="skip the optional chat harness download")
    parser.add_argument("--no-docker", action="store_true", help="do not require Docker (enough for the checks)")
    parser.add_argument("--no-java", action="store_true", help="skip the build of the Java workers")
    options = parser.parse_args()
    try:
        preflight(docker=not options.no_docker)
        for line in bring_along():
            print(line, flush=True)
        python = dependencies(options.dev)
        temporal_cli()
        if not options.no_agent:
            chat_harness(python)
        if not options.no_java:
            java_programs()
        print("Setup ready.", flush=True)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        print(f"Setup failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
