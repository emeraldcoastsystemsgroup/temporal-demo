"""The demonstration's own Kubernetes (``bin/k3s up``): see the pods, change a deployment, call a service, crash a pod.

It speaks to one fixed address on this computer, with the account of one namespace: ``business``
(``k3s/cluster.yaml``) or ``shop`` (``k3s/shop.yaml``). Each account is limited to its own namespace. It never reads
this computer's kubectl settings, so it cannot reach another cluster.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import ssl
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

STATE = Path(__file__).resolve().parent.parent / "k3s" / "state"
"""Where ``bin/k3s`` leaves each account's token, as ``token-<namespace>``, and the cluster's certificate."""

ADDRESS = "https://127.0.0.1:26443"
NODE = "temporal-k3s"
"""The container that is the cluster."""

KILL = """
container=$(crictl ps --quiet --name '^main$' --label "io.kubernetes.pod.name=$1")
kill -9 "$(crictl inspect --output go-template --template '{{.info.pid}}' "$container")"
"""
"""Kill the first process of a pod's container, run on the node, which sees them all."""


class NotRunningError(Exception):
    """Kubernetes is not there."""

    def __init__(self) -> None:
        """Say how to start the cluster."""
        super().__init__("Kubernetes is not running. Start it in a terminal: bin/k3s up")


@dataclass
class Pod:
    """One copy of a program. ``kind`` is worker, service, or tool for n8n; ``app`` is which one."""

    name: str
    app: str
    kind: str
    ready: bool
    state: str
    restarts: int
    uptime: int


class Kubernetes:
    """The cluster's API, as one namespace's account may use it."""

    def __init__(self, namespace: str = "business") -> None:
        """Prepare the connection. The token is read when it is first needed.

        Args:
            namespace: The part of the cluster to work in.
        """
        self.namespace = namespace
        self._http: httpx.AsyncClient | None = None
        self._token = ""

    async def _ask(self, method: str, path: str, **options: Any) -> httpx.Response:
        """One request. The credentials are read again when ``bin/k3s`` has written new ones."""
        try:
            token = (STATE / f"token-{self.namespace}").read_text()
            if self._http is None or token != self._token:
                trust = ssl.create_default_context(cafile=str(STATE / "ca.crt"))
                self._http = httpx.AsyncClient(base_url=ADDRESS, verify=trust, timeout=10)
                self._token = token
            headers = {"Authorization": f"Bearer {token}", **options.pop("headers", {})}
            return await self._http.request(method, path, headers=headers, **options)
        except (OSError, httpx.TransportError) as error:
            raise NotRunningError from error

    async def close(self) -> None:
        """Close the connection."""
        if self._http:
            await self._http.aclose()

    # ------------------------------------------------------------------------------------------------ pods

    async def pods(self) -> list[Pod]:
        """Every pod that is not on its way out, workers first."""
        response = await self._ask("GET", f"/api/v1/namespaces/{self.namespace}/pods")
        items = response.raise_for_status().json()["items"]
        pods = [_pod(item) for item in items if not item["metadata"].get("deletionTimestamp")]
        return sorted(pods, key=lambda pod: (pod.kind != "worker", pod.app, pod.name))

    async def scale(self, app: str, count: int) -> None:
        """Run this many copies. It does what applying a YAML file with another ``replicas`` does.

        Args:
            app: The program to scale.
            count: How many copies to run.
        """
        await self._patch(f"/deployments/{app}/scale", {"spec": {"replicas": count}})

    async def replace(self, app: str) -> None:
        """Replace every pod by a new one, as releasing a new version does.

        Args:
            app: The program to replace.
        """
        stamp = {"kubectl.kubernetes.io/restartedAt": datetime.now(UTC).isoformat()}
        await self._patch(f"/deployments/{app}", {"spec": {"template": {"metadata": {"annotations": stamp}}}})

    async def deployment(self, app: str) -> dict[str, Any]:
        """Read a deployment: what should run, and how far that is.

        Args:
            app: The program.

        Returns:
            The deployment, as Kubernetes describes it.
        """
        response = await self._ask("GET", f"/apis/apps/v1/namespaces/{self.namespace}/deployments/{app}")
        found: dict[str, Any] = response.raise_for_status().json()
        return found

    async def change(self, app: str, change: dict[str, Any]) -> None:
        """Change a deployment. Items of its lists, such as settings, are matched by their names.

        Args:
            app: The program.
            change: The fields to change.
        """
        await self._patch(f"/deployments/{app}", change, "strategic-merge-patch")

    async def rolled_out(self, app: str) -> bool:
        """Tell whether the last change has taken hold: only new pods run, and all of them are ready.

        Args:
            app: The program.

        Returns:
            True when nothing of the old version is left.
        """
        found = await self.deployment(app)
        status, wanted = found["status"], found["spec"]["replicas"]
        counts = [status.get(name, 0) for name in ("replicas", "updatedReplicas", "availableReplicas")]
        return status.get("observedGeneration", 0) >= found["metadata"]["generation"] and counts == [wanted] * 3

    async def log(self, app: str, lines: int = 40) -> list[str]:
        """Read the last lines that the newest pod of a program wrote.

        Args:
            app: The program.
            lines: How many lines.

        Returns:
            The lines, oldest first.
        """
        pods = [pod for pod in await self.pods() if pod.app == app]
        if not pods:
            return []
        newest = min(pods, key=lambda pod: pod.uptime)
        path = f"/api/v1/namespaces/{self.namespace}/pods/{newest.name}/log"
        response = await self._ask("GET", path, params={"tailLines": lines, "container": "main"})
        return response.raise_for_status().text.splitlines()

    async def _patch(self, path: str, change: dict[str, Any], how: str = "merge-patch") -> None:
        """Change a deployment.

        Args:
            path: The deployment's path in the cluster's API.
            change: The fields to change.
            how: The kind of change, as Kubernetes names it.
        """
        response = await self._ask(
            "PATCH",
            f"/apis/apps/v1/namespaces/{self.namespace}{path}",
            json=change,
            headers={"Content-Type": f"application/{how}+json"},
        )
        response.raise_for_status()

    async def settled(self, app: str, count: int, timeout: float = 60) -> None:
        """Wait until exactly this many copies run, all of them ready.

        Args:
            app: The program to wait for.
            count: How many copies there should be.
            timeout: How long to wait, in seconds.

        Raises:
            TimeoutError: They were not ready in time.
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            pods = [pod for pod in await self.pods() if pod.app == app]
            if len(pods) == count and all(pod.ready for pod in pods):
                return
            await asyncio.sleep(0.4)
        raise TimeoutError(f"{app} did not reach {count} ready pods in {timeout:g} s")

    async def crash(self, name: str) -> None:
        """Kill a pod's process (``kill -9``). Kubernetes starts it again.

        It starts a pod at once the first time, and then waits longer after each crash. Nobody wants to watch that, so
        from the second crash on the pod is replaced by a new one, which starts at once.

        Args:
            name: The pod's name.

        Raises:
            LookupError: There is no such pod.
        """
        pod = next((pod for pod in await self.pods() if pod.name == name), None)
        if pod is None:
            raise LookupError(f"there is no pod {name}")
        command = ["docker", "exec", NODE, "sh", "-c", KILL, "_", name]
        done = await asyncio.create_subprocess_exec(*command, stderr=asyncio.subprocess.PIPE)
        _, problem = await done.communicate()
        if done.returncode:
            raise RuntimeError(problem.decode().strip())
        if pod.restarts:
            path = f"/api/v1/namespaces/{self.namespace}/pods/{name}"
            (await self._ask("DELETE", path, params={"gracePeriodSeconds": 0})).raise_for_status()

    # ------------------------------------------------------------------------------------------------ services

    async def call(self, service: str, method: str, path: str, **options: Any) -> Any:
        """Call a microservice through the cluster's API: none of them has an address outside.

        Args:
            service: The microservice to call.
            method: The HTTP method.
            path: The path on that service.
            **options: More of the request, as ``httpx`` takes it.

        Returns:
            The answer's JSON.
        """
        where = f"/api/v1/namespaces/{self.namespace}/services/{service}:80/proxy{path}"
        response = await self._ask(method, where, **options)
        return response.raise_for_status().json()


def _pod(item: dict[str, Any]) -> Pod:
    """One pod, from what Kubernetes says about it."""
    labels, status = item["metadata"]["labels"], item["status"]
    container: dict[str, Any] = next(iter(status.get("containerStatuses", [])), {})
    state = container.get("state", {})
    running = state.get("running")
    waiting = (state.get("waiting") or state.get("terminated") or {}).get("reason", "starting")
    since = datetime.fromisoformat(running["startedAt"]) if running else datetime.now(UTC)
    return Pod(
        name=item["metadata"]["name"],
        app=labels["app"],
        kind=labels["kind"],
        ready=bool(container.get("ready")),
        state=("ready" if container.get("ready") else "starting") if running else waiting,
        restarts=container.get("restartCount", 0),
        uptime=round((datetime.now(UTC) - since).total_seconds()),
    )


def as_dicts(pods: list[Pod]) -> list[dict[str, Any]]:
    """Convert pods to plain data for JSON.

    Args:
        pods: The pods.

    Returns:
        One dict for each.
    """
    return [asdict(pod) for pod in pods]
