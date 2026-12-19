"""An agent whose loop is a workflow: every model call and every tool is a durable step.

``PostWorkflow`` goes round the agentic loop itself: ask the model, run the tools it asks for, ask again, until it
answers (``workflows.py``). Each model call and each tool is an activity (``activities.py``), so a crash in the middle
resumes after the last finished step, a model that is down is retried by Temporal's policy, and the history holds
every input and every choice. A tool that changes something in the order system waits for a person, and runs on a task
queue of its own. Large values are kept beside the history (``blobs.py``).

Because every input and every choice is kept, they can be studied afterwards: how long each action took
(``history.py``), which action the model chose and how that turned out (``actions.py``), and what another model would
have done with the same input (``compare.py``). Once a month the best model becomes the default (``tune.py``).

Any model whose server speaks the chat-completions API works. ``.env`` says which models there are.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
