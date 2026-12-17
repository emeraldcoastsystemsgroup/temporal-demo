"""Run one microservice: ``python -m services inventory --port 8080``, or ``--socket <file>`` instead of a port.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import importlib
import os
from pathlib import Path

import uvicorn

NAMES = [
    *("inventory", "payments", "shipping", "customers", "identity", "notices", "ledger", "webhooks", "checkout"),
    "partner",
]


def main() -> None:
    """Run the service until it is stopped."""
    parser = argparse.ArgumentParser(description="Run one microservice.")
    parser.add_argument("service", choices=NAMES)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--socket", type=Path, help="listen on this file instead of on the network")
    parser.add_argument("--name", default="", help="a label, so this process can be found")
    parser.add_argument("--grace", type=int, default=10, help="seconds running requests get after SIGTERM")
    args = parser.parse_args()

    made = importlib.import_module(f"services.{args.service}").build()
    api = getattr(made, "api", made)
    where = {"host": "0.0.0.0", "port": args.port}
    if args.socket:
        args.socket.parent.mkdir(parents=True, exist_ok=True)
        args.socket.unlink(missing_ok=True)
        os.umask(0o077)  # only this user may connect
        where = {"uds": str(args.socket)}
    print(f"{args.service} on {args.socket or args.port}", flush=True)
    uvicorn.run(api, log_level="warning", timeout_graceful_shutdown=args.grace, **where)


if __name__ == "__main__":
    main()
