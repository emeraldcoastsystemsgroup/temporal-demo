"""An agent whose every turn is a durable step.

A coding agent's own harness (OpenCode, Codex, Cline or Antigravity: ``harnesses.py``) owns the agentic loop: ask the
model, run the tools it picks, ask again, until it answers. The model decides the path while it runs. Temporal goes
round that loop in one of two ways (``shared.py``) and records each step, so a crash in the middle resumes after the
last finished one.

Because every input and every choice is kept, they can be studied afterwards: how long each action took
(``history.py``), which action the model chose and how that turned out (``actions.py``), and what another model would
have done with the same input (``compare.py``). Once a month the best model becomes the default (``tune.py``).

Any of them works with any model whose server speaks the chat-completions API. ``.env`` says which models there are.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
