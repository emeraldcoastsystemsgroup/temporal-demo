"""Models that Cline's library calls: the real library and the real service, against a scripted provider.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from agent import library, models, setup
from blocks.settings import ROOT, save, setting
from demo import providers_api

from .model_server import ModelServer, refuse, say, use

KEY = "a-secret-key"
TOOL = {"type": "function", "function": {"name": "shell", "parameters": {"type": "object", "properties": {}}}}

pytestmark = pytest.mark.skipif(library.folder() is None, reason="Cline is not installed")


@pytest.fixture
def far() -> Iterator[ModelServer]:
    """The provider's own server."""
    server = ModelServer("far")
    yield server
    server.close()


@pytest.fixture
async def service(far: ModelServer, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[None]:
    """The service on a port of its own, with one provider set up that only the library knows."""
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        monkeypatch.setenv("LIBRARY_PORT", str(free.getsockname()[1]))
    save({"NVIDIA_API_KEY": KEY, "NVIDIA_URL": far.url, "NVIDIA_MODELS": "far as Far"})
    environment = {**os.environ, "LIBRARY": str(library.folder()), "LIBRARY_TOKEN": library.token()}
    environment |= {"LIBRARY_PORT": str(library.port()), "SETTINGS_FILE": os.environ["ENV_FILE"]}
    process = subprocess.Popen(["node", str(ROOT / "python/agent/cline/serve.mjs")], env=environment)
    async with httpx.AsyncClient() as http:
        for _ in range(100):
            try:
                await http.get(library.address("nvidia"))
                break
            except httpx.TransportError:
                await asyncio.sleep(0.05)
    yield
    process.kill()
    process.wait()


async def call(**more: Any) -> httpx.Response:
    """Call the model through the service.

    Args:
        **more: What to add to the request.

    Returns:
        The answer.
    """
    model = models.find("nvidia/far")
    request = {"model": "nvidia/far", "messages": [{"role": "user", "content": "Hello"}], **more}
    async with httpx.AsyncClient(headers=model.headers, timeout=20) as http:
        return await http.post(f"{model.url}/chat/completions", json=model.prepared(request))


def pieces(answer: httpx.Response) -> list[dict[str, Any]]:
    """Read a streamed answer.

    Args:
        answer: The response.

    Returns:
        Its pieces, without the mark at the end.
    """
    lines = [line.removeprefix("data: ") for line in answer.text.splitlines() if line.startswith("data: ")]
    assert lines.pop() == "[DONE]"
    return [json.loads(line) for line in lines]


# ------------------------------------------------------------------------------------------------ the list


def test_the_library_brings_its_providers_with_their_fields() -> None:
    known = library.catalogue()
    assert len(known) > 200
    assert [entry["path"] for entry in known["groq"]["fields"]] == ["apiKey", "baseUrl"]
    assert "aws.region" in [entry["path"] for entry in known["bedrock"]["fields"]]
    assert all(entry["fields"] and entry["models"] for entry in known.values())


def test_a_provider_is_listed_once() -> None:
    names = [provider.id for provider in models.providers()]
    assert len(names) == len(set(names))
    through = {provider.id for provider in models.providers() if provider.through_library}
    assert "bedrock" in through and not through & {"groq", "openai-native", "openai-compatible"}


def test_a_field_has_one_setting() -> None:
    assert library.field_setting("bedrock", "aws.accessKey") == "BEDROCK_AWS_ACCESS_KEY"
    assert library.field_setting("openai-native", "baseUrl") == "OPENAI_NATIVE_URL"
    assert library.field_setting("groq", "apiKey") == models.Provider("groq", "Groq", "").name_of("API_KEY")


def test_the_token_is_made_once_and_private() -> None:
    assert library.token() == library.token()
    (path,) = Path(library.shared.STATE_DIR).glob("library.token")
    assert path.stat().st_mode & 0o777 == 0o600


# ------------------------------------------------------------------------------------------------ the calls


async def test_a_streamed_answer_arrives_in_pieces(service: None, far: ModelServer) -> None:
    far.begin(say("Hello there."))
    got = pieces(await call(stream=True))
    assert "".join(piece["choices"][0]["delta"].get("content", "") for piece in got if piece["choices"]) == (
        "Hello there."
    )
    assert got[-1]["usage"]["prompt_tokens"] == 100
    assert next(piece for piece in reversed(got) if piece["choices"])["choices"][0]["finish_reason"] == "stop"


async def test_tool_calls_and_their_results_survive_the_way_there_and_back(service: None, far: ModelServer) -> None:
    far.begin(use(("shell", {"command": "date"})), say("It is Thursday."))
    first = (await call(tools=[TOOL])).json()["choices"][0]
    (asked,) = first["message"]["tool_calls"]
    assert first["finish_reason"] == "tool_calls"
    assert (asked["function"]["name"], json.loads(asked["function"]["arguments"])) == ("shell", {"command": "date"})
    messages = [
        {"role": "system", "content": "Be brief."},
        {"role": "user", "content": "What day is it?"},
        first["message"],
        {"role": "tool", "tool_call_id": asked["id"], "content": "Thursday"},
    ]
    second = (await call(tools=[TOOL], messages=messages)).json()["choices"][0]
    assert second["message"]["content"] == "It is Thursday."
    seen = far.requests[-1]["messages"]
    assert [message["role"] for message in seen] == ["system", "user", "assistant", "tool"]
    assert seen[-1]["tool_call_id"] == seen[-2]["tool_calls"][0]["id"] and "Thursday" in str(seen[-1]["content"])


@pytest.mark.parametrize("status", [400, 401, 429, 503])
async def test_a_refusal_arrives_as_it_was_after_one_request(service: None, far: ModelServer, status: int) -> None:
    far.begin(refuse(status, Retry_After="7"), say("The second try is for the Workflow."))
    answer = await call(stream=True)
    assert (answer.status_code, answer.headers["Retry-After"]) == (status, "7")
    assert answer.json()["error"]["message"] == "no"
    assert len(far.requests) == 1


async def test_a_provider_that_is_away_can_be_tried_again(service: None, far: ModelServer) -> None:
    with socket.socket() as nobody:
        nobody.bind(("127.0.0.1", 0))
        save({"NVIDIA_URL": f"http://127.0.0.1:{nobody.getsockname()[1]}/v1"})
        answer = await call()
    assert answer.status_code == 503 and "cannot be reached" in answer.json()["error"]["message"]


async def test_nobody_calls_it_without_the_token(service: None) -> None:
    async with httpx.AsyncClient() as http:
        assert (await http.get(f"{library.address('nvidia')}/models")).status_code == 401


async def test_the_models_are_the_ones_the_provider_has(service: None) -> None:
    (model,) = await models.serving([models.find("nvidia/far")])
    assert model.up and model.name == "Far on Nvidia"


# ------------------------------------------------------------------------------------------------ the form


async def test_a_key_goes_in_and_never_comes_out(service: None) -> None:
    described = await setup.provider("nvidia")
    key = next(entry for entry in described["fields"] if entry["path"] == "apiKey")
    assert key["saved"] and key["value"] == ""
    assert KEY not in json.dumps(described)


def test_a_saved_key_is_not_sent_to_another_address() -> None:
    setup.fill_in("nvidia", {"apiKey": KEY})
    with pytest.raises(setup.RefusedError, match="Type the key again"):
        setup.fill_in("nvidia", {"baseUrl": "https://example.com/v1"})
    assert setting("NVIDIA_URL") == ""
    setup.fill_in("nvidia", {"baseUrl": "https://example.com/v1", "apiKey": "another"})
    assert (setting("NVIDIA_URL"), setting("NVIDIA_API_KEY")) == ("https://example.com/v1", "another")


@pytest.mark.parametrize(
    ("provider", "values", "says"),
    [
        ("nvidia", {"baseUrl": "file:///etc/passwd"}, "has to begin with"),
        ("nvidia", {"apiKey": "one\nGROQ_API_KEY=two"}, "one line"),
        ("nvidia", {"region": "here"}, "has no field region"),
        ("bedrock", {"aws.authentication": "guess"}, "one of iam, profile, api-key"),
    ],
)
def test_a_value_that_cannot_be_used_is_refused(provider: str, values: dict[str, Any], says: str) -> None:
    with pytest.raises(setup.RefusedError, match=says):
        setup.fill_in(provider, values)


async def test_a_model_is_offered_when_it_has_answered(service: None, far: ModelServer) -> None:
    far.begin(say("Hello."), refuse(400), *[refuse(429)] * 5)
    tried = await setup.use("nvidia", "new", "New, and good")
    assert tried.works and "100 tokens read" in tried.says
    assert not (await setup.use("nvidia", "broken")).works
    assert (await setup.use("nvidia", "busy")).works
    assert [model.id for model in models.offered()][2:] == ["nvidia/far", "nvidia/new", "nvidia/busy"]
    assert models.find("nvidia/new").label == "New and good"
    setup.drop("nvidia/new")
    assert "nvidia/new" not in [model.id for model in models.offered()]


def test_the_page_hears_why_a_form_was_refused() -> None:
    app = FastAPI()
    app.include_router(providers_api.router)
    app.state.pool = SimpleNamespace(ensure=lambda kind: 0, live=list)
    with TestClient(app) as page:
        assert len(page.get("/api/providers").json()["providers"]) > 200
        assert page.get("/api/providers/nobody").status_code == 404
        answer = page.post("/api/providers/nvidia", json={"values": {"baseUrl": "nonsense"}, "model": "far"})
        assert (answer.status_code, answer.json()["detail"]) == (
            400,
            "Base URL has to begin with https:// or http://.",
        )


def test_the_command_says_what_is_missing(tmp_path: Path) -> None:
    environment = {**os.environ, "PATH": str(tmp_path), "CLINE_PATH": ""}
    ran = subprocess.run(
        [sys.executable, "-m", "agent.library"], cwd=ROOT, env=environment, capture_output=True, text=True, check=False
    )
    assert ran.returncode == 1 and "npm install -g cline" in ran.stderr
