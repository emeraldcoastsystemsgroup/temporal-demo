"""The demo's web server: a JSON API over the cluster, the workers and the demonstrations, plus nine pages.

    python -m demo                 then open http://127.0.0.1:8400

Every address begins with a language: ``/python/business`` and ``/java/business`` are the same page, and
``/python/api/overview`` and ``/java/api/overview`` the same call. The workers of that language carry out what a
request starts, and the task queues it reads about are theirs (``languages.py``). A page's address without a language
is sent on to Python's; an API call without one is Python's, for programs that call it, and ``/codec/...`` is called
without one by Temporal's Web UI.

Pages, each under ``/<language>``:
    /?program=<order|release|incident>   the live code: a workflow's own program, and the time it takes, as it runs
    /demonstrations                 the demonstrations, the process view and the workers
    /business                       business processes across microservices in Kubernetes, and their failures
    /distributed                    faults below the programs, and queues under load
    /integrations                   a real ticket system attached to Temporal, and what other products could do
    /training                       a model's training run that goes back past bad data, and forward again
    /chat?view=<inside|outside>&id=<conversation id>    the agent chat, with each turn's steps, context and live output
    /performance?view=<inside|outside>&id=<conversation id>&number=<post>    where an answer's time went, and how
                                    another model does with the same inputs
    /watch?id=<workflow id>         the process view alone, for any workflow; with no id, a list to pick from

API, each under ``/<language>`` as well:
    GET  /api/languages                    the languages: which can run here, and the kinds of worker each has
    GET  /api/overview                     cluster health, workers, task queues, scale results
    GET  /api/scenarios                    the demonstrations: question, answer, buttons
    POST /api/scenarios/{key}              run one (optional JSON body: the button's parameters)
    GET  /api/runs/{run_id}                a run's narration, progress and offered buttons
    POST /api/runs/{run_id}/actions/{id}   press a button a run offers
    GET  /api/workflows                    the recent demo workflows
    GET  /api/workflows/{id}               one workflow: timeline, history, open decision (?key=1 decrypts it)
    POST /api/workflows/{id}/decide        {"choice": "..."}: answer an open decision (a workflow update)
    GET  /api/console                      the dashboard's workers' output
    POST /api/workers                      start a worker ({"kind": one of ``workers.COMMANDS``, "language": a key})
    POST /api/workers/scale                {"count": n}: run exactly n order workers of the request's language
    POST /api/workers/{pid}/crash|stop     kill -9, or a graceful SIGTERM
    POST /api/carrier                      {"down": true | false}
    /api/live/...                          the live code page: see ``live_api.py``
    /api/systems/...                       the pods and what each system holds: see ``systems_api.py``
    /api/chat/...                          the agent chat: see ``chat_api.py``
    /api/performance/...                   times, outcomes and models compared: see ``performance_api.py``
    /api/products/...                      the products that can be attached: see ``products_api.py``
    /api/providers/...                     the settings of the providers of models: see ``providers_api.py``
    /api/training/...                      what a training run and its table hold: see ``training_api.py``
    /codec/...                             decrypts payloads for Temporal's Web UI: see ``codec_api.py``

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Any

from fastapi import Body, FastAPI, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from fastapi.routing import APIRoute
from fastapi.staticfiles import StaticFiles
from starlette.types import ASGIApp, Receive, Scope, Send
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.service import RPCError

import agent.shared
import batch.shared
import business.shared
import busy.shared
import live.shared
import n8n.shared
import payroll.shared
import pipeline.workflow
import purchase.shared
import releases.shared
import reports.shared
import script.shared
import tickets.shared
import training.shared
from tour.shared import CARRIER_DOWN, STATE_DIR, TASK_QUEUE, WEB_UI, connect

from . import (
    chat_api,
    codec_api,
    languages,
    live_api,
    observe,
    performance_api,
    products_api,
    providers_api,
    systems_api,
    training_api,
)
from .live import LiveDesk
from .scenarios import Scenarios
from .stories import STORIES
from .workers import WorkerPool

STATIC = Path(__file__).parent / "static"

JsonBody = Annotated[dict[str, Any], Body()]
"""A JSON object in the request body."""

QUEUES = (
    TASK_QUEUE,
    purchase.shared.TASK_QUEUE,
    pipeline.workflow.TASK_QUEUE,
    agent.shared.TASK_QUEUE,
    releases.shared.TASK_QUEUE,
    payroll.shared.TASK_QUEUE,
    reports.shared.TASK_QUEUE,
    batch.shared.TASK_QUEUE,
    business.shared.GENERAL,
    business.shared.PAYMENTS,
    business.shared.FINANCE,
    n8n.shared.TASK_QUEUE,
    script.shared.TASK_QUEUE,
    tickets.shared.QUEUE,
    training.shared.TASK_QUEUE,
    training.shared.GPU_TASK_QUEUE,
    *busy.shared.QUEUES.values(),
    *(program.queue for program in live.shared.PROGRAMS.values()),
)
"""Every task queue the demo's workers poll, as Python names it. Another language's has an ending of its own."""


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Connect once at start-up; stop the dashboard's own workers on the way out.

    Args:
        app: The web application.
    """
    pool = WorkerPool()
    app.state.pool = pool
    client = languages.following(await connect())
    app.state.scenarios = Scenarios(client, pool)
    languages.attach(app.state.scenarios.stage.company.kubernetes)
    app.state.desks = {story.program.name: LiveDesk(client, pool, story(client)) for story in STORIES}
    watching = [asyncio.create_task(desk.watch()) for desk in app.state.desks.values()]
    try:
        yield
    finally:
        for watch, desk in zip(watching, app.state.desks.values(), strict=True):
            watch.cancel()
            await desk.story.close()
        await app.state.scenarios.close()
        languages.attach(None)
        await app.state.scenarios.stage.company.kubernetes.close()
        pool.shutdown()


app = FastAPI(title="Temporal demonstrations", lifespan=lifespan, docs_url="/api/docs", redoc_url=None)
app.mount("/static", StaticFiles(directory=STATIC), name="static")
app.include_router(chat_api.router)
app.include_router(codec_api.router)
app.include_router(live_api.router)
app.include_router(performance_api.router)
app.include_router(products_api.router)
app.include_router(providers_api.router)
app.include_router(systems_api.router)
app.include_router(training_api.router)
WEB_UI_ORIGINS = {WEB_UI, WEB_UI.replace("localhost", "127.0.0.1")}
"""Temporal's Web UI, another origin, whose pages call the codec routes from the browser."""

LOCAL_NAMES = ("127.0.0.1", "localhost")
"""The names under which this computer reaches the page. The page listens on 127.0.0.1 only."""

CHANGES = {"POST", "PUT", "PATCH", "DELETE"}
"""The methods that change something: start a run, crash a worker, post to the agent."""

app.add_middleware(
    CORSMiddleware,
    allow_origins=sorted(WEB_UI_ORIGINS),
    allow_methods=["POST"],
    allow_headers=["content-type", "x-namespace", "authorization"],
)


def refusal(host: str | None, port: int | None, method: str, origin: str | None, path: str) -> str | None:
    """Say why a request may not reach the page, or None when it may.

    A web site that a person visits can make the browser send requests here. The address must therefore be this
    computer's own name with the page's port, which stops a site that points its own name at 127.0.0.1 (DNS
    rebinding). A change must come from the page itself, or for the codec routes from Temporal's Web UI, which stops
    another site from pressing the page's buttons (cross-site request forgery). A program such as the Temporal CLI
    sends no Origin and is let through. Nothing in the cluster calls the page: it listens on 127.0.0.1.

    Args:
        host: The request's Host header.
        port: The port the page listens on.
        method: The request's method.
        origin: The request's Origin header, if it has one.
        path: The request's path.

    Returns:
        The reason for refusing it, or None.
    """
    own = {f"{name}:{port}" for name in LOCAL_NAMES}
    if host not in own:
        return f"this page answers only at {' or '.join(sorted(own))}"
    allowed = {f"http://{address}" for address in own} | (WEB_UI_ORIGINS if path.startswith("/codec/") else set())
    if method in CHANGES and origin is not None and origin not in allowed:
        return f"a change from {origin} is not accepted: only this page may make one"
    return None


LANGUAGE = "demo.language"
"""Where ``LanguageInPath`` leaves the language of a request, in its ASGI scope."""


class LanguageInPath:
    """Read the language from the first part of the address, and pass on the rest: ``/java/business`` is ``/business``.

    It runs right after ``only_from_this_computer``, so everything after it sees the address without the language, and
    a request from elsewhere is refused before it is sent anywhere. A page's address with no language is sent on to
    the first language's, so that the address always says which one runs; so is the language alone, ``/java``, to
    ``/java/``. A key that names no language is not taken off, and the address is not found.
    """

    def __init__(self, app: ASGIApp) -> None:
        """Wrap the application.

        Args:
            app: What handles the request after this.
        """
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Take the language off the address, or send the visitor to an address that has one.

        Args:
            scope: The request.
            receive: Reads its body.
            send: Writes the answer.
        """
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path: str = scope["path"]
        key, slash, rest = path[1:].partition("/")
        query = scope.get("query_string", b"").decode("latin-1")
        if key in languages.LANGUAGES:
            if not slash:
                await RedirectResponse(f"/{key}/" + (f"?{query}" if query else ""), 308)(scope, receive, send)
                return
            raw: bytes = scope.get("raw_path") or path.encode()
            scope = {**scope, "path": f"/{rest}", "raw_path": raw[len(key) + 1 :], LANGUAGE: key}
        elif scope["method"] in ("GET", "HEAD") and path in pages():
            target = f"/{languages.DEFAULT}{path}" + (f"?{query}" if query else "")
            await RedirectResponse(target, 308)(scope, receive, send)
            return
        await self.app(scope, receive, send)


def pages() -> set[str]:
    """List the addresses of the pages: the routes that answer GET and are no part of the API's description."""
    return {
        route.path
        for route in app.routes
        if isinstance(route, APIRoute) and not route.include_in_schema and "GET" in (route.methods or ())
    }


@app.middleware("http")
async def in_the_chosen_language(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
    """Keep the language the page named for this request and for the tasks it starts; see ``languages.choose``.

    It is the innermost of the three: a request that is refused never gets this far.

    Args:
        request: The web request.
        call_next: Passes the request on.

    Returns:
        The answer.
    """
    choice = languages.choose(request.scope.get(LANGUAGE))
    try:
        if languages.chosen().key != languages.DEFAULT:
            await languages.look()
        return await call_next(request)
    finally:
        languages.restore(choice)


@app.middleware("http")
async def revalidate_page_files(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
    """Make browsers check for a newer page, script or stylesheet on every load, so edits show on reload.

    Args:
        request: The web request.
        call_next: Passes the request on.

    Returns:
        The answer, with the header that makes browsers check.
    """
    response = await call_next(request)
    if not request.url.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-cache"
    return response


app.add_middleware(LanguageInPath)  # the others after it see the address without the language


@app.middleware("http")
async def only_from_this_computer(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
    """Refuse a request that another web site sent through a person's browser; see ``refusal``. It runs first of all.

    Args:
        request: The web request.
        call_next: Passes the request on.

    Returns:
        The answer, or a 403 that says why.
    """
    port = request.scope.get("server", (None, None))[1]
    why = refusal(request.headers.get("host"), port, request.method, request.headers.get("origin"), request.url.path)
    return JSONResponse({"detail": why}, 403) if why else await call_next(request)


def _scenarios() -> Scenarios:
    """Find the demonstrations, which ``lifespan`` made."""
    return app.state.scenarios  # type: ignore[no-any-return]


def _client() -> Client:
    """Find the connection to Temporal, which ``lifespan`` opened."""
    return _scenarios().stage.client


def _pool() -> WorkerPool:
    """Find the worker processes, which ``lifespan`` looks after."""
    return app.state.pool  # type: ignore[no-any-return]


def _run(run_id: str) -> Any:
    """Find a run by its id.

    Args:
        run_id: The run's id.

    Raises:
        HTTPException: There is no such run.
    """
    run = _scenarios().runs.get(run_id)
    if run is None:
        raise HTTPException(404, f"no run {run_id!r}")
    return run


# ------------------------------------------------------------------------------------------------ pages


@app.get("/", include_in_schema=False)
async def live_page() -> FileResponse:
    """Serve the live code page."""
    return FileResponse(STATIC / "live.html")


@app.get("/demonstrations", include_in_schema=False)
async def demonstrations_page() -> FileResponse:
    """Serve the demonstrations page."""
    return FileResponse(STATIC / "demonstrations.html")


@app.get("/business", include_in_schema=False)
async def business_page() -> FileResponse:
    """Serve the business processes page."""
    return FileResponse(STATIC / "business.html")


@app.get("/distributed", include_in_schema=False)
async def distributed_page() -> FileResponse:
    """Serve the distributed systems page."""
    return FileResponse(STATIC / "distributed.html")


@app.get("/integrations", include_in_schema=False)
async def integrations_page() -> FileResponse:
    """Serve the integrations page."""
    return FileResponse(STATIC / "integrations.html")


@app.get("/training", include_in_schema=False)
async def training_page() -> FileResponse:
    """Serve the training page."""
    return FileResponse(STATIC / "training.html")


@app.get("/chat", include_in_schema=False)
async def chat() -> FileResponse:
    """Serve the agent chat page."""
    return FileResponse(STATIC / "chat.html")


@app.get("/performance", include_in_schema=False)
async def performance_page() -> FileResponse:
    """Serve the performance page."""
    return FileResponse(STATIC / "performance.html")


@app.get("/watch", include_in_schema=False)
async def watch() -> FileResponse:
    """Serve the process view on its own."""
    return FileResponse(STATIC / "watch.html")


# ------------------------------------------------------------------------------------------------ overview


@app.get("/api/languages")
async def language_list() -> list[dict[str, Any]]:
    """List the languages the demo's Temporal work is written in.

    Returns:
        Each language: whether it can run here and what is missing if not, whether this request chose it, the kinds
        of worker it has, and the parts it leaves to Python with the reason for each.
    """
    await languages.look()
    return languages.described()


@app.get("/api/overview")
async def overview() -> dict[str, Any]:
    """Cluster health, the workers, the task queues and the scale results, in one call.

    The task queues are those of the request's language: each under its real name, with the name Python gives it as
    ``base`` and the key of the language whose workers poll it.
    """
    client = _client()
    health = await observe.cluster_health(client)
    queues: list[dict[str, Any]] = []
    names = [(real, base) for base in QUEUES for real in languages.queues(base)]
    if health["ok"]:
        try:
            queues = list(await asyncio.gather(*(observe.task_queue(client, real) for real, _ in names)))
        except (TimeoutError, RPCError) as error:
            health = {**health, "ok": False, "error": str(error) or "the service did not answer"}
    for queue, (real, base) in zip(queues, names, strict=True):
        queue["base"] = base
        queue["language"] = languages.DEFAULT if real == base else languages.of(base).key
    return {
        "health": health,
        "web_ui": WEB_UI,
        "workers": [worker.as_dict() for worker in _pool().live()],
        "queues": queues,
        "language": languages.chosen().key,
        "carrier_down": CARRIER_DOWN.exists(),
        "scale_results": _scenarios().stage.scale_results,
    }


@app.get("/api/console")
async def console(since: float = 0) -> list[dict[str, Any]]:
    """Return the console lines of the workers this page started.

    Args:
        since: Only lines newer than this Unix time.

    Returns:
        The lines, oldest first.
    """
    return [line for line in _pool().console if float(line["t"]) > since]  # type: ignore[arg-type]


# ------------------------------------------------------------------------------------------------ demonstrations


@app.get("/api/scenarios")
async def scenarios(page: str = "") -> list[dict[str, Any]]:
    """List one page's demonstrations.

    Args:
        page: The page's name.

    Returns:
        Each demonstration's question, answer and buttons, in order.
    """
    return [scenario.as_dict() for scenario in _scenarios().catalog.values() if scenario.page == page]


@app.post("/api/scenarios/{key}")
async def run_scenario(key: str, params: JsonBody | None = None) -> dict[str, Any]:
    """Start a demonstration; poll its run for the narration.

    Args:
        key: The demonstration's key.
        params: The options of the button that was pressed.

    Returns:
        The new run.
    """
    if key not in _scenarios().catalog:
        raise HTTPException(404, f"no scenario {key!r}")
    return _scenarios().launch(key, params or {}).as_dict()


@app.get("/api/runs/{run_id}")
async def run_state(run_id: str) -> dict[str, Any]:
    """Return a run's narration, buttons, progress and result.

    Args:
        run_id: The run's id.
    """
    return _run(run_id).as_dict()  # type: ignore[no-any-return]


@app.post("/api/runs/{run_id}/actions/{action}")
async def press(run_id: str, action: str) -> dict[str, Any]:
    """Press one of the buttons a run is offering.

    Args:
        run_id: The run's id.
        action: The button's id.

    Returns:
        The run after the press.
    """
    run = _run(run_id)
    try:
        run.press(action)
    except ValueError as error:
        raise HTTPException(409, str(error)) from error
    return run.as_dict()  # type: ignore[no-any-return]


# ------------------------------------------------------------------------------------------------ workflows


@app.get("/api/workflows")
async def workflows(limit: int = 15) -> list[dict[str, Any]]:
    """List the newest demo workflows.

    Args:
        limit: How many to list.

    Returns:
        The workflows, newest first.
    """
    return await observe.recent_workflows(_client(), max(1, min(100, limit)))


@app.get("/api/workflows/{workflow_id}")
async def workflow(workflow_id: str, key: bool = False) -> dict[str, Any]:
    """One workflow, as the service knows it, folded into a timeline; decrypted only when asked with ``key``.

    Args:
        workflow_id: The workflow's id.
        key: Whether to decrypt what is encrypted.

    Returns:
        The workflow's state, timeline and events.
    """
    opener = payroll.shared.codec().open if key else None
    try:
        return (await observe.workflow_view(_client(), workflow_id, opener=opener)).as_dict()
    except RPCError as error:
        raise HTTPException(404, str(error)) from error


@app.post("/api/workflows/{workflow_id}/decide")
async def decide(workflow_id: str, body: JsonBody) -> dict[str, Any]:
    """Answer a workflow's open decision through its ``decide`` update; a refused choice is a 409 with the reason.

    Args:
        workflow_id: The workflow's id.
        body: The ``choice`` that was made.

    Returns:
        The workflow's confirmation.

    Raises:
        HTTPException: The workflow refused the choice.
    """
    handle = _client().get_workflow_handle(workflow_id)
    try:
        result = await handle.execute_update("decide", str(body.get("choice", "")))
    except WorkflowUpdateFailedError as error:
        raise HTTPException(409, observe.refusal(error)) from error
    except RPCError as error:
        raise HTTPException(404, str(error)) from error
    return {"result": result}


# ------------------------------------------------------------------------------------------------ workers


@app.post("/api/workers")
async def start_worker(body: JsonBody | None = None) -> dict[str, Any]:
    """Start one worker process.

    Args:
        body: The ``kind`` of worker, and the key of its ``language``. The default is an order worker, in the
            language that carries out the kind for this request.

    Returns:
        The new worker.
    """
    body = body or {}
    language = str(body["language"]) if body.get("language") else None
    if language is not None and language not in languages.LANGUAGES:
        raise HTTPException(400, f"no language {language!r}: there is {', '.join(languages.LANGUAGES)}")
    try:
        return _pool().start(str(body.get("kind", "orders")), language=language).as_dict()
    except ValueError as error:
        raise HTTPException(400, str(error)) from error


@app.post("/api/workers/scale")
async def scale_workers(body: JsonBody) -> list[dict[str, Any]]:
    """Run exactly this many order workers of the request's language.

    Args:
        body: The ``count`` of order workers to run.

    Returns:
        The workers of that language that run now.
    """
    return [worker.as_dict() for worker in _pool().scale(max(0, min(8, int(body.get("count", 1)))))]


@app.post("/api/workers/{pid}/{how}")
async def signal_worker(pid: int, how: str) -> dict[str, Any]:
    """Crash (kill -9) or gracefully stop (SIGTERM) one worker.

    Args:
        pid: The worker's process id.
        how: ``crash`` or ``stop``.

    Returns:
        The worker that was signalled.
    """
    actions = {"crash": _pool().crash, "stop": _pool().stop}
    if how not in actions:
        raise HTTPException(404, f"no worker action {how!r}")
    try:
        return actions[how](pid).as_dict()
    except LookupError as error:
        raise HTTPException(404, str(error)) from error


@app.post("/api/carrier")
async def carrier(body: JsonBody) -> dict[str, bool]:
    """Take the pretend carrier's API down, or bring it back.

    Args:
        body: ``down`` is true or false.

    Returns:
        Whether the carrier is down now.
    """
    STATE_DIR.mkdir(exist_ok=True)
    if body.get("down"):
        CARRIER_DOWN.touch()
    else:
        CARRIER_DOWN.unlink(missing_ok=True)
    return {"carrier_down": CARRIER_DOWN.exists()}
