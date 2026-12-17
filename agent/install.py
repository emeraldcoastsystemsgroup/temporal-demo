"""Download the pinned version of OpenCode into ``bin/``: ``python -m agent.install``.

The file is checked against the checksum below before anything is unpacked.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import hashlib
import io
import platform
import sys
import tarfile
from pathlib import Path

import httpx

VERSION = "2.5.1"
OPENCODE = Path(__file__).resolve().parent.parent / "bin" / "opencode"
"""Where the program goes. Kept out of the repository: it is 268 MB."""

BUILDS = {
    "aarch64": ("arm64", "6afc1b953127381518082622e338aec53d4f11f4840d99c3123e3b8845f23372"),
    "x86_64": ("x64", "44fb9fb3de611c98ea42a1f5b5fc016952044f69afafd392b86f867b64291def"),
}
"""For each processor: the name of its build, and the SHA-256 of the archive."""


def main() -> None:
    """Download, check and unpack."""
    if sys.platform != "linux" or platform.machine() not in BUILDS:
        sys.exit("The harness runs on Linux, on an ARM or Intel 64-bit processor.")
    build, checksum = BUILDS[platform.machine()]
    name = f"opencode-linux-{build}.tar.gz"
    url = f"https://github.com/anomalyco/opencode/releases/download/v{VERSION}/{name}"
    print(f"downloading {url}")
    archive = httpx.get(url, follow_redirects=True, timeout=600).raise_for_status().content
    if hashlib.sha256(archive).hexdigest() != checksum:
        sys.exit("The download does not match its checksum. Nothing was installed.")
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        program = tar.extractfile("opencode")
        assert program is not None
        OPENCODE.write_bytes(program.read())
    OPENCODE.chmod(0o755)
    print(f"installed OpenCode {VERSION} as {OPENCODE}")


if __name__ == "__main__":
    main()
