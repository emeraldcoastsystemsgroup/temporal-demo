# Working on the code

[Back to the front page](../README.md)

## What is in the repository

`python/` holds the Python packages with the Temporal work. `java/` holds the same workflows and steps in Java, one
folder for each feature under the same name, and `typescript/` holds the training workflow in TypeScript.
[One demo, two languages](LANGUAGES.md) lists what is written in Java so far and how the two are kept the
same. The pages (`demo/`), the stand-in services (`services/`), the tools and the tests are at the top. The project's Python environment has `python/` on its path, so imports and commands have
no prefix: `from tour.shared import connect`, `python -m tour.worker`.

| Folder | What it is |
|---|---|
| `python/blocks/` | Reusable building blocks: `HumanTask` (a workflow base class that pauses for a person's decision), `Inbox` (messages from other systems, each counted once), `Undo` (a saga's undo steps), standard step settings (timeouts, heartbeat, retry policy, step labels), the worker runner every worker uses, the encryption codec, a heartbeat helper, access to one Kubernetes namespace (`kubernetes.py`), the faults below the programs (`containers.py`), the rule that scales workers (`scaler.py`) and a small locked JSON store |
| `python/live/` | The three programs of the Live code page, their steps, the checkout's releases (`shop.py`) and the checks on a model's advice (`advice.py`) |
| `python/tour/` | The order process: charge, reserve, a person's approval for large orders, ship, receipt; undo on a "no" or a cancel |
| `python/purchase/` | The purchase request: a loop, a branch, a pause for a person, and a loop until the supplier confirms |
| `python/pipeline/` | Five existing functions, each wrapped in one line, chained as a durable process |
| `services/` | The seven systems as microservices, each with its own database, the receiver for their messages, and the checkout that the Live code page releases and breaks |
| `python/business/` | The three business processes, their steps, and the worker with its three roles |
| `k3s/`, `bin/k3s` | The Kubernetes cluster, the YAML for the services, the workers, n8n and the ticket system, and the script that runs it |
| `python/n8n/` | The trial request that n8n hands to Temporal: its workflow, activities and worker, and the two n8n workflows |
| `python/connect/` | One connector for every product that describes its API: the products (`products.toml`, `products.py`), their descriptions (`describe.py`), the activity that carries out any operation (`call.py`), what a workflow calls (`shared.py`) and signed webhooks (`hooks.py`) |
| `python/tickets/` | Tickets worked on by a workflow: the workflow and its sweep, the way from a webhook to it (`door.py`), and what prepares the ticket system (`attach.py`) |
| `python/busy/` | Two queues with too much to do: jobs of two customers, and prices from a partner that refuses more than five requests a second |
| `python/script/` | An ordinary release script (`release.py`), its functions as activities, and the workflow that calls them |
| `python/handles/` | An agent's data readable only by its own worker: one keyring for each agent (`keys.py`), its values sealed beside Temporal (`sealed.py`), and a workflow whose state and history hold only handles (`workflow.py`, `activities.py`); [An agent's data, by handle](HANDLES.md) |
| `python/agent/` | The AI agent, whose loop is a workflow: the conversation and the loop of each post (`workflows.py`), the model call, the ordinary tools and the privileged ones (`activities.py`), the tools on offer and which need a person (`toolbox.py`), the sandbox they run in (`sandbox.py`, `box/`), the large values kept beside the history (`blobs.py`), the order system (`shop.py`) and the names and values they share (`shared.py`); the models to choose from and the call of one (`providers.toml`, `models.py`, `setup.py`, `stream.py`), the actions and their outcomes (`actions.py`), the record read back (`history.py`) and counted (`analysis.py`), the comparison (`rerun.py`, `compare.py`) and the monthly check (`tune.py`) |
| `python/releases/` | One invoice process in three versions, the release steps (`deploy.py`) and the replay check (`check.py`) |
| `python/payroll/` | A payroll run whose data is encrypted before it leaves the worker |
| `python/reports/` | A report on a schedule (`schedule.py` creates and deletes it) |
| `python/batch/` | Hundreds of statements, one child process each, with a limit on how many run at once; one that fails is counted and the rest go on |
| `python/training/` | A LoRA trained in segments, with a checkpoint after each. The workflow leaves bad sections out and goes back to the checkpoint before their first use (`workflows.py`); the steps are the same for every trainer (`activities.py`, `trainer.py`); the data is a Delta Lake table (`data.py`). Two trainers: a language model on a graphics card (`gpu.py`, rows from `dolly.py`) and a small one in plain Python for the tests (`small.py`, `lora.py`, `checkpoints.py`) |
| `java/blocks/` | The building blocks in Java, one class for each Python module a Java feature needs: step settings (`Policy`), cancelling (`Cancel`), a person's decision (`Human`, `HumanTask`, `AsksAPerson`), messages (`Inbox`, `TakesMessages`), undo steps (`Undo`), heartbeats (`Work`), the locked JSON store (`Store`), numbers written as Python writes them (`Numbers`), the settings and the connection (`Settings`, `Connect`), the worker runner (`Runner`, `Args`) and the listing the contract check reads (`Contract`) |
| `java/<feature>/` | The same feature in Java, for `tour`, `training`, `purchase`, `pipeline`, `batch`, `reports`, `payroll`, `busy`, `releases`, `n8n`, `script` and `handles` so far ([the list](LANGUAGES.md#what-is-written-in-which-language)). A Java worker polls the Python task queue's name with `-java` after it |
| `java/build.gradle`, `java/gradlew`, `bin/java` | One Gradle project for all the Java, built for Java 8 with warnings as errors. `./bin/java build` builds it with the Gradle wrapper; `./bin/java <class> ...` runs a class with the built libraries |
| `typescript/training/` | The training workflow again in TypeScript, calling the same steps |
| `demo/maps.py` | Each business process as a map of boxes, and where one run is on it: the Business processes page and the Process monitor draw it (`process-map.js`) |
| `demo/` | The web server (`app.py`, `chat_api.py`, `codec_api.py`, `systems_api.py`, `products_api.py`), the systems as the pages use them (`company.py`), the Live code page (`live_api.py`, `live.py`, `live_chart.py`, `stories.py`, `source.py`), the reset before a presentation (`stage.py`), the demonstrations (`scenarios/`), the worker manager (`workers.py`), the list of languages and the choice of one (`languages.py`), the process view's data (`observe.py`, `timeline.py`), the Performance page (`performance_api.py`, `performance.py`), what the Training page shows of a run and its table (`training_api.py`) and the pages (`static/`) |
| `tools/` | `bootstrap.py` is what `bin/setup` runs: it checks the computer, makes `.venv`, installs the pinned libraries and the Temporal CLI, and says whether the chat's sandbox can be made; `smoke.py` is `./bin/demo test`: it runs real demonstrations through the pages and fails when one fails, in Python or, with `--language java`, on workers in Java; `record_histories.py` records the histories that later versions must replay; `make_env.py` builds `.env` from keys you have; `headers.py` keeps the author and the version in every file's header; `languages.py` compares what the Java offers with what the Python offers, name by name, and writes the table in `docs/LANGUAGES.md`; `same_question.py` shows that a model does not always answer the same; `check_judge.py` tests the comparison of two answers on pairs sorted by hand |
| `tests/` | Workflow, activity and page-logic tests on the SDK's time-skipping test server, with the real microservices over HTTP, the agent's real sandbox and two scripted model servers, and the n8n wrapper around a small engine in Node.js; they never touch the cluster, Kubernetes or a real model. `tests/histories/` holds the recorded histories that every version must replay. The agent's tests that need a sandbox are skipped, with the reason, where none can be made |
| `bin/demo` | Starts everything and opens the pages |
| `bin/setup`, `bin/check` | `bin/setup` prepares the checkout (`tools/bootstrap.py`); `bin/check` runs the whole local gate: lint, formatting, strict types, the Java build where a JDK is found, and every test, without Docker |
| `.githooks/` | `pre-push` runs `bin/check` before a push. Turn it on once per clone: `git config core.hooksPath .githooks` |
| `cluster/`, `bin/cluster` | The Temporal Service in Docker Compose, and the script that starts, stops, inspects or wipes it |
| `docs/TOUR.md` | A one-hour guided tour on the command line, step by step, with what you should see |

## Reusable pieces

![The process monitor: one workflow's steps, waits and decisions, drawn from its history](process-monitor.webp)

**The process view** (`<process-view workflow-id="...">` in `demo/static/js/components/process-view.js`), alone at
http://localhost:8400/watch, draws any workflow from its event history, whatever the workflow is. The server folds the history into a timeline
(`demo/timeline.py`): steps, loops, branches, agentic turns, child processes, waits, decisions, inputs and the
outcome. Two optional
conventions make it richer:

* a step's summary labels it (`step_options(seconds, "Loop: check item 2 of 3")`); a summary beginning `Loop:` or
  `Branch:` tags the step as a loop iteration or the branch taken. The same labels appear in the Temporal Web UI;
* a workflow that inherits `blocks.human.HumanTask` answers the `awaiting` query and accepts the `decide` update, so
  the view shows its open question with one button per option. The update's validator refuses a choice that is not
  offered before anything reaches the history, and the button reports why.

**A person's decision in a workflow** is one line with `HumanTask`:

```python
decision = await self.ask_person(
    "Approve purchase-0142 for $1,800?", ["approve", "reject"], timeout=timedelta(days=3), on_timeout="reject"
)
```

**Encryption** is one argument to the client: `connect(encrypted_converter(codec))`, with `EncryptionCodec` from
`python/blocks/codec.py`. Workflow and activity code does not change.

**The pages' other components** (`demo/static/js/components/`) are plain custom elements with no framework or build
step: `question-list`, `run-log`, `process-list`, `worker-panel`, `status-bar`, `scale-results`, `chat-list`,
`chat-panel`, `context-view`, `turns-view`, `stored-view`, `workspace-view`, `pod-list`, `system-facts`, `json-view` (a JSON text as a tree that
folds), `code-view` (a program with its running line), `time-chart`, `run-times`, `live-controls`, `model-compare`,
`model-default`, `action-table`, `run-chart` (one panel for each number of a run), `product-list`, `ticket-list`,
`training-facts` (a training run's table and its own record, side by side), `page-nav` (the tabs). Each page only wires them together (`js/pages/`).

## From the command line

```bash
source .venv/bin/activate                  # once in each terminal: the project's Python and libraries
python -m tour.worker                      # an order worker; Ctrl-C kills it at once, SIGTERM drains it
python -m tour.start --amount 5000         # an order that waits for approval
python -m purchase.worker                  # a purchase worker
python -m purchase.start --unit-price 600  # a request over the limit: waits for a manager
bin/temporal workflow update execute --workflow-id <id> --name decide --input '"approve"'
python -m tour.load --count 300            # a load test; compare one worker with four
python -m pipeline.worker                  # the five-step worker
python -m pipeline.start acme              # one contract through the five steps

python -m business.start order             # an order in Kubernetes; --address Antarctica is refused
python -m business.start customer --name "Sam Rivera"    # needs a review
python -m business.start subscription

python -m agent.worker                     # an agent worker: the loop, the model calls and the ordinary tools
python -m agent.worker --privileged        # shop order and decide (orders placed in a chat also need tour.worker)
python -m agent.start "what is in stock?"  # one post; --chat continues a conversation, --model chooses one

python -m releases.worker --build v1       # an invoice worker on version 1 (or v2)
python -m releases.deploy current v2       # send new invoices to version 2; `status` shows what is still running
python -m releases.check <workflow id>     # replay a running invoice against each version of the code

python -m reports.worker
python -m reports.schedule create --every 30   # without --every: nightly at 02:00 America/Chicago time

python -m batch.worker
python -m batch.start --count 1000 --at-once 100

python -m training.worker
python -m training.start --spoiled 100     # a section of the data is far off: the run finds it and goes back
PYTHONPATH=python .venv-gpu/bin/python -m training.worker --gpu    # with a graphics card: see docs/TRAINING.md
python -m training.start --real --junk 300      # a LoRA on a language model; 12 answers are junk
python -m training.start --spoiled 100 --typescript   # the workflow in TypeScript; needs `npm run worker` in typescript/training
python -m training.start --spoiled 100 --java         # the workflow in Java; needs its worker, see docs/TRAINING.md

python -m handles.worker --agent a         # agent a's worker, with a's keys and no other; see docs/HANDLES.md
python -m handles.start --agent a "some text"    # seal it, work on it by handle, open the result

./bin/java build                                      # the Java, once and after a change; needs a JDK, 17 or newer
./bin/java docs                                       # the Java's documentation, with javadoc's strict checks
./bin/java tour.Worker                                # the order process in Java, on the task queue orders-java
./bin/java tour.Start --amount 250                    # an order that the Java worker carries out
python -m tools.languages                             # does the Java offer what the Python offers?

bin/temporal workflow show -w <payroll id> --codec-endpoint http://localhost:8400/codec   # read an encrypted process
```

## Conventions

* **Header.** Every source file starts with a comment that says what it is for, then the author and the version.
  `pyproject.toml` holds both. `python -m tools.headers --write` corrects the headers, and
  `python -m tools.headers --set 1.1.0` gives the project a new version.
* **Comments.** Every module, class and function says what it does. Python uses Google-style docstrings (`Args:`,
  `Returns:`, `Raises:`); JavaScript and TypeScript use JSDoc, and Java uses Javadoc. A test has none: its name says
  what it proves. Comments inside a function explain why, not what.
* **Names** are whole words: `purchase_order`, not `po`.
* **Formatting** is done by Ruff and Prettier, at 120 columns.
* **Files written by others** keep their own source and licence: three files in `cluster/` are Temporal's
  (`cluster/LICENSE`).

`tests/test_conventions.py` fails when a header, a comment or a name does not follow this.

## Checks

```bash
source .venv/bin/activate
ruff check . && ruff format --check .      # lint, docstrings and formatting
mypy                                        # strict type checking of every package
pytest                                      # about five minutes, on the SDK's test server
python -m tools.record_histories            # record tests/histories/*-<version>.json again from the code as it is
./bin/java build                            # the Java, with every warning an error
python -m tools.languages                   # the Java against the Python: workflows, steps, signals, fields
npx prettier@3.6.2 --check "demo/static/**/*.{js,css}"
```

Opening the folder in VS Code (`code .` in the `temporal-demo` folder) uses `.vscode/`: the project's `.venv` as the
interpreter (completions, go-to-definition and type checking through Pylance), Ruff on save, the tests in the
Testing panel, and launch configurations for the server, a worker and the tests.

For the Java, VS Code needs Red Hat's Java extension and Microsoft's Java debugger, Java Projects, test runner and
Gradle extensions (`.vscode/extensions.json` recommends them), and a JDK 21 for the language server, named in your
own settings as `java.jdt.ls.java.home` (the code is still built for Java 8). Then completions, `Ctrl+click` to a
method, class or file, and `Shift+F12` for every use work in `java/`; `Ctrl+Shift+B` builds the Java; the Gradle view
lists every Gradle task on a right click (java › Tasks › distribution › installDist); and the Run and Debug list has
a Java order worker and "A Java worker of the open file's feature", with breakpoints. The language server and the
Gradle import take about 1.5 GB of memory; `java/gradle.properties` makes Gradle's own process small and short-lived.
