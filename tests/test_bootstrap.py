"""Verify executable downloads fail closed and setup notices changed dependency inputs.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import subprocess
import tarfile
from pathlib import Path

import pytest

from tools import bootstrap


def archive(member: str = "temporal", symlink: bool = False) -> bytes:
    """Make an executable archive for the installer tests.

    Args:
        member: The archive member's path.
        symlink: Make the member a symlink instead of an executable.

    Returns:
        The archive bytes.
    """
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as package:
        entry = tarfile.TarInfo(member)
        entry.size = 4
        if symlink:
            entry.type, entry.linkname, entry.size = tarfile.SYMTYPE, "/etc/passwd", 0
        package.addfile(entry, io.BytesIO(b"demo"))
    return buffer.getvalue()


def test_a_verified_executable_is_installed_atomically(tmp_path: Path):
    content = archive()
    destination = tmp_path / "temporal"
    bootstrap.install_archive(content, hashlib.sha256(content).hexdigest(), "temporal", destination)
    assert destination.read_bytes() == b"demo"
    assert destination.stat().st_mode & 0o111
    assert not destination.with_suffix(".download").exists()


def test_a_wrong_checksum_preserves_the_previous_executable(tmp_path: Path):
    destination = tmp_path / "temporal"
    destination.write_bytes(b"previous")
    with pytest.raises(ValueError, match="checksum"):
        bootstrap.install_archive(archive(), "wrong", "temporal", destination)
    assert destination.read_bytes() == b"previous"


def test_archive_symlinks_cannot_read_host_files(tmp_path: Path):
    content = archive(symlink=True)
    with pytest.raises(ValueError, match="regular executable"):
        bootstrap.install_archive(content, hashlib.sha256(content).hexdigest(), "temporal", tmp_path / "temporal")
    assert not (tmp_path / "temporal").exists()
    assert not (tmp_path / "temporal.download").exists()


def test_changing_a_lock_invalidates_setup(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(bootstrap, "ROOT", tmp_path)
    for name in ("pyproject.toml", "requirements.txt", "requirements-dev.txt"):
        (tmp_path / name).write_text("first")
    before = bootstrap.dependency_stamp(False)
    (tmp_path / "requirements-dev.txt").write_text("second")
    assert bootstrap.dependency_stamp(False) == before
    assert bootstrap.dependency_stamp(True) != before
    (tmp_path / "requirements.txt").write_text("third")
    assert bootstrap.dependency_stamp(False) != before


def test_a_half_made_environment_without_pip_is_not_usable(tmp_path: Path):
    python = tmp_path / ".venv" / "bin" / "python"
    python.parent.mkdir(parents=True)
    python.write_text("#!/bin/sh\necho 'No module named pip' >&2\nexit 1\n")
    python.chmod(0o755)
    assert not bootstrap.usable(tmp_path / ".venv")
    assert not bootstrap.usable(tmp_path / "nothing")


def test_without_python3_venv_setup_says_what_to_install(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    def fail(self: object, environment: Path) -> None:
        """Fail the way ensurepip does when python3-venv is missing."""
        Path(environment).mkdir()
        raise subprocess.CalledProcessError(1, ["ensurepip"])

    monkeypatch.setattr(bootstrap.venv.EnvBuilder, "create", fail)
    with pytest.raises(RuntimeError, match="sudo apt install python3-venv"):
        bootstrap.make_environment(tmp_path / ".venv")
    assert not (tmp_path / ".venv").exists(), "a half-made environment is not left behind"


def test_the_checks_need_no_docker(monkeypatch: pytest.MonkeyPatch):
    def no_docker(command: list[str], **options: object) -> None:
        """Fail like a computer without Docker."""
        raise AssertionError(f"Docker was asked: {command}")

    monkeypatch.setattr(bootstrap.shutil, "which", lambda name: None if name == "docker" else f"/usr/bin/{name}")
    monkeypatch.setattr(bootstrap.subprocess, "run", no_docker)
    bootstrap.preflight(docker=False)
    with pytest.raises(RuntimeError, match="docker"):
        bootstrap.preflight(docker=True)


def test_a_failed_harness_download_warns_and_setup_goes_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
):
    def offline(*command: str) -> None:
        """Fail like a download without a network."""
        raise subprocess.CalledProcessError(1, list(command))

    monkeypatch.setattr(bootstrap, "ROOT", tmp_path)
    monkeypatch.setattr(bootstrap.sandbox, "problem", lambda: "")
    monkeypatch.setattr(bootstrap, "run", offline)
    bootstrap.chat_harness(tmp_path / "python")
    assert "python -m agent.install" in capsys.readouterr().out


def test_setup_says_why_the_chat_is_off(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]):
    monkeypatch.setattr(bootstrap.sandbox, "problem", lambda: "The system does not let bubblewrap make a sandbox.")
    bootstrap.chat_harness(Path("python"))
    assert "The chat is off: The system does not let bubblewrap make a sandbox." in capsys.readouterr().out


def test_the_help_shows_no_header_lines(capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch):
    from tools import record_histories, smoke

    for tool in (bootstrap, smoke, record_histories):
        monkeypatch.setattr("sys.argv", ["tool", "--help"])
        with pytest.raises(SystemExit):
            asyncio.run(tool.main()) if asyncio.iscoroutinefunction(tool.main) else tool.main()
        shown = capsys.readouterr().out
        assert "Author:" not in shown and "Version:" not in shown, tool.__name__


def test_the_demo_names_a_port_that_another_program_holds(tmp_path: Path):
    import re
    import socket

    text = (bootstrap.ROOT / "bin" / "demo").read_text()
    functions = re.search(r"taken\(\) \{.*?\n\}\n", text, re.DOTALL)
    assert functions, "bin/demo defines taken and need_port"
    (tmp_path / "docker").write_text("#!/bin/sh\nexit 0\n")  # Docker runs no container of this demo
    (tmp_path / "docker").chmod(0o755)
    environment = {"PATH": f"{tmp_path}:/usr/bin:/bin"}
    with socket.socket() as other_program:
        other_program.bind(("127.0.0.1", 0))
        other_program.listen()
        port = other_program.getsockname()[1]
        held = subprocess.run(
            ["bash", "-c", f"{functions.group()}\nneed_port {port} 'the Web UI' temporal-ui"],
            capture_output=True,
            text=True,
            env=environment,
        )
    assert held.returncode == 1
    assert f"Port {port} (the Web UI) is already in use by another program" in held.stderr
    free = subprocess.run(["bash", "-c", f"{functions.group()}\nneed_port {port} x temporal-ui"], env=environment)
    assert free.returncode == 0


def old_checkout(root: Path) -> None:
    """Make a checkout as a pull leaves it: the packages in ``python/``, and what git ignores at the old places.

    Args:
        root: The folder to make it in.
    """
    for name in ("tour", "payroll", "training"):
        (root / "python" / name).mkdir(parents=True)
        (root / "python" / name / "__init__.py").touch()
    (root / "tour" / "state").mkdir(parents=True)
    (root / "tour" / "state" / "ledger.json").write_text("{}")
    (root / "tour" / "__pycache__").mkdir()
    (root / "tour" / "__pycache__" / "shared.cpython-312.pyc").touch()
    (root / "payroll" / "state").mkdir(parents=True)
    (root / "payroll" / "state" / "payload.key").write_text("old key")
    (root / "training" / "typescript" / "node_modules" / "left").mkdir(parents=True)
    (root / "training" / "state" / "checkpoints").mkdir(parents=True)
    (root / "training" / "state" / "checkpoints" / "one").write_text("weights")


def test_state_left_at_a_package_s_old_place_comes_along(tmp_path: Path):
    old_checkout(tmp_path)
    said = bootstrap.bring_along(tmp_path)
    assert (tmp_path / "python" / "tour" / "state" / "ledger.json").read_text() == "{}"
    assert (tmp_path / "python" / "payroll" / "state" / "payload.key").read_text() == "old key"
    assert (tmp_path / "python" / "training" / "state" / "checkpoints" / "one").read_text() == "weights"
    left = [name for name in ("tour", "payroll", "training") if (tmp_path / name).exists()]
    assert left == [], "an old folder, even an empty one, would hide the package"
    assert said == [f"Moved what was left in {name}/ to python/{name}/." for name in ("payroll", "tour", "training")]
    assert bootstrap.bring_along(tmp_path) == [], "a second run finds nothing to do"


def test_a_file_that_is_already_at_the_new_place_is_not_written_over(tmp_path: Path):
    old_checkout(tmp_path)
    (tmp_path / "python" / "payroll" / "state").mkdir()
    (tmp_path / "python" / "payroll" / "state" / "payload.key").write_text("new key")
    (tmp_path / "tour" / "notes.txt").write_text("a person's own file")
    said = bootstrap.bring_along(tmp_path)
    assert (tmp_path / "python" / "payroll" / "state" / "payload.key").read_text() == "new key"
    assert (tmp_path / "payroll" / "state" / "payload.key").read_text() == "old key"
    assert (tmp_path / "tour" / "notes.txt").exists() and not (tmp_path / "tour" / "state").exists()
    assert [line.split(" ", 1)[0] for line in said if "still holds files" in line] == ["payroll/", "tour/"]


def test_a_checkout_that_never_had_the_old_places_is_left_alone(tmp_path: Path):
    (tmp_path / "python" / "tour" / "state").mkdir(parents=True)
    (tmp_path / "python" / "tour" / "state" / "ledger.json").write_text("{}")
    assert bootstrap.bring_along(tmp_path) == []
    assert (tmp_path / "python" / "tour" / "state" / "ledger.json").read_text() == "{}"
