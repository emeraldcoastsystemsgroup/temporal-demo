# When something looks wrong

[Back to the front page](../README.md)

| You see | Why, and what to do |
|---|---|
| The header says the cluster is not answering | `bin/cluster up` |
| The business page says Kubernetes is not running | `bin/k3s up` |
| The pods run, but a business process sits on its first step | Temporal's containers were made again and have a new address: `bin/k3s deploy` |
| A process sits on its first step | No worker on its task queue: the page starts one when a demonstration runs, or run the worker module |
| Every step fails with `activity Heartbeat timeout` | A worker started before the code changed is running old code: stop it and start a new one |
| Shipping keeps failing with 503 | The carrier is down: "Bring back" in the header, or `rm python/tour/state/carrier-down` |
| In the chat, the model call keeps retrying and says the model answered 502 or 503 | The model's server does not answer, or the model is switched off: start the server or press "Bring the model back" |
| It keeps retrying and says the model answered 429 | The provider's limit is reached. Wait, or press **Stop** and choose another model |
| The list of models is empty or an entry says "down" | `.env` names no model, or its server is not running: `python -m tools.make_env` looks again |
| An approved order sits on its step and nothing happens | No privileged worker serves `agent-privileged`: the chat page starts one with each post, or run `python -m agent.worker --privileged` |
| A post ends with "the model refused the request" | The model's server took the request as wrong (400, 401, 404, 413, 422): the key, the model's name or the size of the context. It is not tried again; post again after you fixed it, or choose another model |
| The chat page says the chat is off | It says why: bubblewrap is missing (`sudo apt install bubblewrap`), or the system does not let it make a sandbox ([Let bubblewrap make its sandbox](AGENT.md#let-bubblewrap-make-its-sandbox)) |
| `./bin/demo` says a port is already in use | Another program holds it; `ss -ltnp 'sport = :<port>'` shows which. Stop it, then run `./bin/demo` again |
| The Live code page says `Stuck: the new code does not match the steps already taken` | The file was changed above a step that has already run: put the old steps back and save |
| The training page says it trains with the small trainer | The trainer on the graphics card is switched off until `.env` names its Python as `TRAINING_PYTHON`, and the run's first line says whether none is named or none is at that path: [make one and name it](TRAINING.md#try-it-with-a-graphics-card). It is off at first because a model loaded onto a full card can push other programs off it |
| A training run says no `training-gpu` worker has run for 30 s | The worker with the graphics card stopped; the console on the right of the page says why. Most often the card has no memory left |
| `address already in use` from `python -m demo` | It is already running: open http://127.0.0.1:8400, or use `--port 8401` |
