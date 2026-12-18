"""The real trainer: a LoRA on a small language model, on a graphics card.

The model is Qwen2.5-0.5B-Instruct, with its weights frozen. The adapter is a LoRA on the attention of every layer,
made with the PEFT library: 96 small tables, 540,672 numbers, against the model's 494 million. A checkpoint is the
adapter and the optimizer's state, which is what a run needs to go on from it exactly.

Everything here is set so that the same steps from the same checkpoint give the same adapter, number for number: the
adapter's first numbers come from the run's seed, the attention is computed the plain way (the fast way is not the
same twice), and the graphics card is told to prefer the same answer over the quickest one. So a checkpoint's name,
which is made from its contents, proves that two runs ended on the same adapter.

This module needs ``torch``, ``transformers`` and ``peft``, and a graphics card. Nothing else in the project does;
see ``docs/TRAINING.md`` for the environment.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import hashlib
import math
import os
from pathlib import Path
from typing import Any

import torch
from peft import LoraConfig, get_peft_model
from transformers import AutoModelForCausalLM, AutoTokenizer

from . import dolly, shared
from .shared import Row, TrainingRequest

MODEL = "Qwen/Qwen2.5-0.5B-Instruct"
"""The model whose weights stay frozen."""

RANK, SCALE, PLACES = 8, 16, ["q_proj", "v_proj"]
"""The adapter: the rank of its tables, how strongly it counts (alpha), and the parts of the attention it is on."""

RATE = 2e-4
"""How far one step moves the adapter (the learning rate of AdamW)."""

LONGEST = 256
"""The most tokens of a row that are read. The rest is cut off."""

MEASURED_AT_ONCE = 16
"""How many rows are measured in one pass when nothing is learned."""

WARMED_UP_FOR = 8
"""The rows of a step the worker takes the memory for when it starts. A run with larger steps takes more later."""

END = "<|im_end|>"
"""What the model writes when its answer is complete."""


def folder() -> Path:
    """Give the folder the checkpoints are kept in."""
    return shared.STATE_DIR / "checkpoints"


class Lora:
    """A trainer of a LoRA adapter on a language model. A row's loss is the mean cross-entropy of its answer."""

    def __init__(self) -> None:
        """Load the model onto the graphics card, put the adapter on it, and take one step to warm up."""
        os.environ.setdefault("CUBLAS_WORKSPACE_CONFIG", ":4096:8")
        # First of all: a computer whose memory is nearly full may not get this once the model is loaded.
        torch.zeros(1, device="cuda")
        torch.use_deterministic_algorithms(True, warn_only=True)
        torch.backends.cuda.matmul.allow_tf32 = False
        torch.backends.cudnn.allow_tf32 = False
        self._tokenizer: Any = AutoTokenizer.from_pretrained(MODEL)
        base = AutoModelForCausalLM.from_pretrained(MODEL, dtype=torch.float32, attn_implementation="eager")
        settings = LoraConfig(r=RANK, lora_alpha=SCALE, lora_dropout=0.0, target_modules=PLACES, task_type="CAUSAL_LM")
        self._model: Any = get_peft_model(base.to("cuda"), settings)
        self._adapter: list[tuple[str, Any]] = [
            (name, table) for name, table in self._model.named_parameters() if table.requires_grad
        ]
        self._optimizer: Any = None
        self._loaded: dict[str, Any] = {}
        self._steps = 0
        self._rows: list[Row] = []
        self._loss: Any = None
        # The first pass through a model is slow, and so is the first one that needs more memory than any before.
        # A step of a run must not be: a worker that is silent is taken for lost. So the largest step and the largest
        # measurement are done once here, and the memory they took is kept.
        longest = {"instruction": "word " * LONGEST, "context": "", "response": "word " * LONGEST}
        self._losses([longest] * WARMED_UP_FOR).mean().backward()
        self._model.zero_grad(set_to_none=True)
        self._measured([longest] * MEASURED_AT_ONCE)

    def _losses(self, rows: list[Row]) -> Any:
        """Measure rows against the adapter as it is now.

        The model reads the question and the answer, and is asked at each token of the answer how likely it found
        that token. The question's tokens do not count.

        Args:
            rows: The rows: an ``instruction``, a ``context`` that may be empty, and a ``response``.

        Returns:
            The loss of each row, as a tensor on the graphics card that the adapter can learn from.
        """
        tokens, wanted = [], []
        for row in rows:
            question = row["instruction"] + ("\n\n" + row["context"] if row["context"] else "")
            asked = [{"role": "user", "content": question}]
            prompt = self._tokenizer.apply_chat_template(asked, tokenize=False, add_generation_prompt=True)
            head = self._tokenizer(prompt, add_special_tokens=False)["input_ids"]
            tail = self._tokenizer(row["response"] + END, add_special_tokens=False)["input_ids"]
            tokens.append((head + tail)[:LONGEST])
            wanted.append(([-100] * len(head) + tail)[:LONGEST])
        width, filler = max(map(len, tokens)), self._tokenizer.pad_token_id
        text = torch.tensor([line + [filler] * (width - len(line)) for line in tokens], device="cuda")
        real = torch.tensor([[1] * len(line) + [0] * (width - len(line)) for line in tokens], device="cuda")
        answer = torch.tensor([line + [-100] * (width - len(line)) for line in wanted], device="cuda")[:, 1:]
        guesses = self._model(input_ids=text, attention_mask=real).logits[:, :-1]
        each = torch.nn.functional.cross_entropy(
            guesses.reshape(-1, guesses.size(-1)), answer.reshape(-1), ignore_index=-100, reduction="none"
        ).view(answer.size(0), -1)
        return each.sum(1) / (answer != -100).sum(1).clamp(min=1)

    def _measured(self, rows: list[Row]) -> list[float]:
        """Measure rows against the adapter as it is now, a few at a time, without learning.

        Args:
            rows: The rows.

        Returns:
            The loss of each row.
        """
        losses: list[float] = []
        with torch.no_grad():
            for first in range(0, len(rows), MEASURED_AT_ONCE):
                losses += [float(loss) for loss in self._losses(rows[first : first + MEASURED_AT_ONCE]).tolist()]
        return losses

    def _state(self) -> dict[str, Any]:
        """Give what a checkpoint holds: the steps taken, the adapter, and the optimizer's memory of earlier steps."""
        return {
            "steps": self._steps,
            "adapter": {name: table.detach().cpu().clone() for name, table in self._adapter},
            "optimizer": [
                {name: value.detach().cpu().clone() for name, value in sorted(memory.items())}
                for memory in (self._optimizer.state.get(table, {}) for _, table in self._adapter)
            ],
        }

    def _write(self, state: dict[str, Any]) -> str:
        """Write a checkpoint under a name made from its contents.

        Args:
            state: What ``_state`` gives.

        Returns:
            The checkpoint's name.
        """
        contents = hashlib.sha256(str(state["steps"]).encode())
        for name, table in state["adapter"].items():
            contents.update(name.encode() + table.numpy().tobytes())
        for memory in state["optimizer"]:
            for name, value in memory.items():
                contents.update(name.encode() + value.numpy().tobytes())
        name = contents.hexdigest()[:16]
        target = folder() / f"{name}.pt"
        if not target.exists():
            folder().mkdir(parents=True, exist_ok=True)
            # Written under another name first: a worker that dies half way leaves no checkpoint that is half one.
            unfinished = target.with_suffix(f".{os.getpid()}.part")
            torch.save(state, unfinished)
            os.replace(unfinished, target)
        return name

    def begin(self, request: TrainingRequest) -> str:
        """Save the adapter as it is before any training.

        One of an adapter's two tables starts as small random numbers and the other as zeros, so that the adapter
        changes nothing at first. The random numbers are drawn here, from the run's seed, and not by the library.

        Args:
            request: The run. Its seed decides the adapter's first numbers.

        Returns:
            The checkpoint's name.
        """
        source = torch.Generator().manual_seed(request.seed)
        adapter = {}
        for name, table in self._adapter:
            edge = 1 / math.sqrt(table.shape[1])
            drawn = torch.empty(table.shape).uniform_(-edge, edge, generator=source)
            adapter[name] = drawn if "lora_A" in name else torch.zeros(table.shape)
        return self._write({"steps": 0, "adapter": adapter, "optimizer": [{} for _ in self._adapter]})

    def load(self, request: TrainingRequest, checkpoint: str) -> None:
        """Take up a checkpoint: the adapter and the optimizer's state, exactly as they were saved.

        Args:
            request: The run.
            checkpoint: The checkpoint's name.
        """
        state = torch.load(folder() / f"{checkpoint}.pt", map_location="cpu", weights_only=True)
        self._optimizer = torch.optim.AdamW([table for _, table in self._adapter], lr=RATE)
        self._loaded = {name: table.to("cuda") for name, table in state["adapter"].items()}
        for (name, table), memory in zip(self._adapter, state["optimizer"], strict=True):
            table.data.copy_(self._loaded[name])
            if memory:
                # The optimizer keeps its count of steps as a single number in ordinary memory, and the rest with
                # the adapter.
                self._optimizer.state[table] = {
                    name: value if value.dim() == 0 else value.to("cuda") for name, value in memory.items()
                }
        self._model.zero_grad(set_to_none=True)
        self._steps = state["steps"]
        self._rows, self._loss = [], None

    def at_checkpoint(self, rows: list[Row]) -> list[float]:
        """Measure rows against the checkpoint that was loaded, whatever was learned since. Nothing is learned.

        Args:
            rows: The rows.

        Returns:
            The loss of each row.
        """
        now = {name: table.detach().clone() for name, table in self._adapter}
        # What ``forward`` kept to learn from was computed with the adapter that is put aside here: it is not used.
        self._loss = None
        try:
            for name, table in self._adapter:
                table.data.copy_(self._loaded[name])
            return self._measured(rows)
        finally:
            for name, table in self._adapter:
                table.data.copy_(now[name])

    def forward(self, rows: list[Row]) -> list[float]:
        """Measure a step's rows against the adapter as it is now, and remember them for ``learn``.

        Args:
            rows: The rows of one step. There may be none.

        Returns:
            The loss of each row.
        """
        self._rows, self._loss = rows, None
        if not rows:
            return []
        losses = self._losses(rows)
        self._loss = losses.mean()
        return [float(loss) for loss in losses.tolist()]

    def learn(self) -> None:
        """Take one optimizer step on the rows of the last ``forward``. With no rows, only count the step."""
        self._steps += 1
        if not self._rows:
            return
        loss = self._losses(self._rows).mean() if self._loss is None else self._loss
        self._optimizer.zero_grad(set_to_none=True)
        loss.backward()
        self._optimizer.step()
        self._loss = None

    def save(self) -> str:
        """Save the adapter and the optimizer's state as they are now.

        Returns:
            The checkpoint's name, made from its contents: the same state always has the same name.
        """
        return self._write(self._state())

    def held_back(self, request: TrainingRequest) -> list[Row]:
        """Give the rows a finished adapter is measured with. No run trains on them.

        Args:
            request: The run.

        Returns:
            The rows: the last ones of the set.
        """
        return dolly.held_back()
