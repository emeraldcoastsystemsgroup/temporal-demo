"""Which models there are, what each server is sent, and where the settings come from.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from agent import harnesses, models
from agent.shared import OPENCODE_ID
from blocks.settings import listed, setting
from tools import make_env

from .model_server import ModelServer, refuse, say

KEY = "a-secret-key"


@pytest.fixture
def settings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An empty settings file of the test's own."""
    path = tmp_path / "own.env"
    path.touch()
    monkeypatch.setenv("ENV_FILE", str(path))
    return path


def write(path: Path, text: str) -> None:
    """Fill a settings file, and make sure that its time of saving differs from before.

    Args:
        path: The file.
        text: What it holds from now on.
    """
    before = path.stat().st_mtime_ns
    path.write_text(text)
    os.utime(path, ns=(before + 1_000_000, before + 1_000_000))


# ------------------------------------------------------------------------------------------------ the settings


def test_the_environment_wins_over_the_file(settings: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    write(settings, "GROQ_MODELS=one, two ,\nGROQ_URL='http://a#b'\n")
    assert (setting("GROQ_URL"), listed("GROQ_MODELS"), setting("GROQ_READS", "5")) == (
        "http://a#b",
        ["one", "two"],
        "5",
    )
    monkeypatch.setenv("GROQ_MODELS", "three")
    assert listed("GROQ_MODELS") == ["three"]
    assert "GROQ_URL" not in os.environ  # programs this application starts must not inherit what is in the file


def test_a_change_of_the_file_counts_at_once(settings: Path) -> None:
    write(settings, "OLLAMA_MODELS=one")
    assert [model.id for model in models.offered()] == ["one"]
    write(settings, "OLLAMA_MODELS=two")
    assert [model.id for model in models.offered()] == ["two"]


# ------------------------------------------------------------------------------------------------ the models


def test_a_provider_needs_a_key_and_models(settings: Path) -> None:
    write(settings, "GROQ_MODELS=openai/gpt-oss-120b")
    assert models.offered() == []
    write(settings, f"GROQ_API_KEY={KEY}")
    assert models.offered() == []
    write(settings, f"GROQ_API_KEY={KEY}\nGROQ_MODELS=openai/gpt-oss-120b, qwen/qwen3.8-27b as Qwen3.8 27B")
    first, second = models.offered()
    assert (first.id, first.name) == ("groq/openai/gpt-oss-120b", "gpt-oss-120b on Groq")
    assert (second.id, second.name, second.served) == (
        "groq/qwen/qwen3.8-27b",
        "Qwen3.8 27B on Groq",
        "qwen/qwen3.8-27b",
    )
    assert first.headers == {"Authorization": f"Bearer {KEY}"}
    assert KEY not in repr(first)


def test_local_models_come_first_and_keep_their_names(settings: Path) -> None:
    write(settings, f"GROQ_API_KEY={KEY}\nGROQ_MODELS=far\nVLLM_MODELS=near as Near")
    assert [(model.id, model.name) for model in models.offered()] == [("near", "Near"), ("groq/far", "far on Groq")]
    assert [model.id for model in models.checked()] == ["near"]  # the monthly check spends nothing by itself
    write(settings, f"GROQ_API_KEY={KEY}\nGROQ_MODELS=far\nVLLM_MODELS=near as Near\nAGENT_CHECK_MODELS=near,groq/far")
    assert [model.id for model in models.checked()] == ["near", "groq/far"]


def test_the_default_can_be_named(settings: Path) -> None:
    with pytest.raises(LookupError, match="no model is switched on"):
        models.find("")
    write(settings, "VLLM_MODELS=big, small\nAGENT_MODEL=small")
    assert models.find("").id == "small"
    models.choose("big", "It is better.", 1.0)
    assert models.find("").id == "big"


def test_each_server_gets_a_request_it_accepts(settings: Path) -> None:
    write(settings, f"VLLM_MODELS=near\nGROQ_API_KEY={KEY}\nGROQ_MODELS=far\nGEMINI_API_KEY={KEY}\nGEMINI_MODELS=other")
    near, far, gemini = models.offered()
    call = {"id": "1", "type": "function", "function": {"name": "shell", "arguments": "{}"}}
    request = {
        "model": "near",
        "messages": [{"role": "assistant", "tool_calls": [call]}],
        "chat_template_kwargs": {"enable_thinking": False},
    }
    assert near.prepared(request) == request
    assert far.prepared(request) == {"model": "far", "messages": request["messages"]}
    (signed,) = gemini.prepared(request)["messages"][0]["tool_calls"]
    assert signed == {**call, "extra_content": models.STAND_IN_SIGNATURE}
    assert "extra_content" not in call  # the recorded input stays as it was


async def test_a_server_says_what_its_models_can_read(settings: Path) -> None:
    server = ModelServer("near")
    write(settings, f"VLLM_URL={server.url}\nVLLM_MODELS=near\nOLLAMA_URL=http://127.0.0.1:9/v1\nOLLAMA_MODELS=gone")
    near, gone = await models.serving(models.offered())
    server.close()
    assert (near.up, near.reads, gone.up, gone.reads) == (True, 32_000, False, None)


# ------------------------------------------------------------------------------------------------ filling in .env


async def test_the_settings_are_filled_in_from_keys_in_another_project(
    settings: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    works, poor = ModelServer("good"), ModelServer("costly")
    works.begin(say("Hello."))
    poor.begin(refuse(402))
    places = [
        models.Provider("groq", "Groq", works.url, suggests=("good as Good",)),
        models.Provider("mistral", "Mistral", poor.url, suggests=("costly",)),
        models.Provider("xai", "xAI", works.url, also=("GROK_KEY",)),
    ]
    monkeypatch.setattr(make_env, "providers", lambda: places)
    other = tmp_path / "other.env"
    other.write_text(f"GROQ_API_KEY={KEY}\nMISTRAL_API_KEY=poor-key\nUNRELATED=1\n")
    monkeypatch.setattr("sys.argv", ["make_env", "--from", str(other)])
    await make_env.main()
    works.close()
    poor.close()
    text = settings.read_text()
    assert f"GROQ_API_KEY={KEY}\nGROQ_MODELS='good as Good'\n" in text
    assert "# Mistral: the account needs billing\nMISTRAL_API_KEY=poor-key\nMISTRAL_MODELS=\n" in text
    assert "XAI_API_KEY=\n" in text and "UNRELATED" not in text
    assert settings.stat().st_mode & 0o777 == 0o600
    assert (works.keys, poor.keys) == ([f"Bearer {KEY}"], ["Bearer poor-key"])  # each key went to its own provider


def test_the_example_lists_every_setting_and_no_key() -> None:
    assert (make_env.ROOT / ".env.example").read_text() == make_env.write({}, {})


def test_a_rewrite_keeps_what_the_form_saved() -> None:
    kept = {"BEDROCK_AWS_REGION": "us-east-2", "AGENT_MODEL": "bot-fast"}
    lines = make_env.write({}, kept).splitlines()
    assert lines[-1] == "BEDROCK_AWS_REGION=us-east-2" and lines.count("AGENT_MODEL=bot-fast") == 1


# ------------------------------------------------------------------------------------------------ the harnesses


def test_a_harness_is_found_by_its_setting(settings: Path, tmp_path: Path) -> None:
    program = tmp_path / "my-codex"
    program.touch()
    write(settings, f"CODEX_PATH={program}\nAGENT_HARNESS=codex")
    assert harnesses.find("").id == "codex" and harnesses.find("").program == program
    write(settings, "CODEX_PATH=/nowhere/codex")
    assert harnesses.find("codex").program is None
    assert harnesses.find("").id == OPENCODE_ID
    with pytest.raises(LookupError):
        harnesses.find("nothing")


def test_a_model_served_under_another_name_is_called_by_where_it_came_from():
    from tools.make_env import _called

    assert _called("local-model", "/models/Org/Llama-3.3-70B") == "local-model as Llama 3.3 70B"
    assert _called("Llama-3.3-70B", "Org/Llama-3.3-70B") == "Llama-3.3-70B"
    assert _called("local-model", "") == "local-model"
