"""Run the dashboard: ``python -m demo [--port 8400]``. It listens on this computer only (127.0.0.1).

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse

import uvicorn


def main() -> None:
    """Parse the port and serve the dashboard until Ctrl-C."""
    parser = argparse.ArgumentParser(description="Run the Temporal demo dashboard.")
    parser.add_argument("--port", type=int, default=8400)
    args = parser.parse_args()
    print(f"Temporal demo dashboard: http://127.0.0.1:{args.port}  (Ctrl-C stops it and its workers)", flush=True)
    uvicorn.run("demo.app:app", host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
