# One demo, two languages

[Back to the front page](../README.md)

The Temporal work of this demo is written twice: in Python in `python/` and in Java in `java/`. The two share no code.
A workflow is started by its name, a step is asked for by its name, and a value travels as JSON, so the languages meet
only in Temporal, and one can stand in for the other:

- `python/<feature>/` and `java/<feature>/` hold the same workflow, the same steps and the same worker. A file has the
  same name in both: `python/tour/workflows.py` and `java/tour/OrderWorkflowImpl.java`,
  `python/tour/activities.py` and `java/tour/ActivitiesImpl.java`, `python/blocks/policy.py` and
  `java/blocks/Policy.java`.
- `typescript/` holds one workflow a third time, the training run, to show what a third language costs
  ([Training](TRAINING.md#in-another-language)).
- Everything that is not Temporal work is there once and both languages use it: the pages (`demo/`), the stand-in
  services (`services/`), the cluster, the tools and these documents. A service that a step only calls over HTTP is
  not written again.

## Run it in Java

The Java programs run on any Java from 8 on. Building them needs a JDK, 11 or newer; Gradle comes with the
repository's `java/gradlew`, which fetches it the first time.

```bash
./bin/java build                          # compile java/ into java/build/install/
./bin/java tour.Worker                    # an order worker, in Java
./bin/java tour.Start --amount 5000       # start an order on it; it waits for approval
```

Each Python command has its Java twin with the same options, and both print the same lines:

| | Python | Java |
|---|---|---|
| A worker | `python -m tour.worker --name w2 --slots 20` | `./bin/java tour.Worker --name w2 --slots 20` |
| Start a run | `python -m tour.start --amount 5000` | `./bin/java tour.Start --amount 5000` |
| The task queue | `orders` | `orders-java` |

A Java worker polls the Python worker's task queue with `-java` at its end. Workers of two languages must not share a
task queue: each would take workflow tasks the other started, and neither can replay the other's. The task queue a
run is started on therefore decides which language carries it out, and nothing else does: the workflow has the same
name, `OrderWorkflow`, in both.

```bash
bin/temporal workflow start --type OrderWorkflow --task-queue orders       --workflow-id order-1 --input '{"order_id": "order-1", "customer": "pat@example.com", "amount": 50}'
bin/temporal workflow start --type OrderWorkflow --task-queue orders-java  --workflow-id order-2 --input '{"order_id": "order-2", "customer": "pat@example.com", "amount": 50}'
```

The stand-in systems are shared too. The pretend bank's ledger is one file, whichever language charged the card, and
both take the same lock before they write it (`python/blocks/store.py`, `java/blocks/Store.java`).

## What is written in which language

`python -m tools.languages --write` makes this table from the code.

<!-- languages: begin (python -m tools.languages --write) -->

| Feature | Workflows | Steps | Python | Java |
| --- | --- | --- | --- | --- |
| `agent` | `CheckModelsWorkflow`, `CompareWorkflow`, `ConversationWorkflow`, `PostWorkflow` | 12 | yes | not yet |
| `batch` | `BatchWorkflow`, `StatementWorkflow` | 2 | yes | not yet |
| `business` | `OnboardingWorkflow`, `OrderToCashWorkflow`, `SubscriptionWorkflow` | 12 | yes | not yet |
| `busy` | `JobWorkflow`, `QuoteWorkflow` | 2 | yes | not yet |
| `live` | `IncidentWorkflow`, `LiveOrderWorkflow`, `ReleaseWorkflow` | 9 | yes | not yet |
| `n8n` | `N8nWorkflow` | 2 | yes | not yet |
| `payroll` | `PayrollWorkflow` | 2 | yes | not yet |
| `pipeline` | `FiveStepProcess` | 5 | yes | not yet |
| `purchase` | `PurchaseWorkflow` | 5 | yes | not yet |
| `releases` | `InvoiceWorkflow` | 3 | yes | not yet |
| `reports` | `ReportWorkflow` | 2 | yes | not yet |
| `script` | `ScriptWorkflow` | 1 | yes | not yet |
| `tickets` | `SweepWorkflow`, `TicketWorkflow` | 1 | yes | not yet |
| `tour` | `OrderWorkflow` | 6 | yes | 1 workflow, 6 steps |
| `training` | `TrainingWorkflow` | 4 | yes | 1 workflow, its steps stay in Python |

<!-- languages: end -->

## How the two stay the same

Nothing is copied between the folders, so three checks keep them from drifting apart. All three are part of
`./bin/check`.

1. **The contract.** `python -m tools.languages` lists what the Python offers Temporal and what the Java offers
   (`./bin/java blocks.Contract` prints the Java list), and fails when a feature that has a folder in `java/` lacks a
   workflow or a step that Python has, or has another signal, query or update, another number of arguments, or other
   fields in a value of the same name.
2. **The same tests, once for each pairing.** `tests/test_tour_languages.py` runs an order with the workflow and the
   steps in Java, with the workflow in Java and the steps in Python, and with the workflow in Python and the steps in
   Java. An order that both languages carry out must leave the same history: the same steps in the same order with
   the same labels, input, timeouts and retry rule, the same timers, the same results, and the same end.
3. **The same numbers and words.** A result is compared as text, so `$1,234.50`, a tracking number, a refusal and a
   failure's type are the same to the last character. `java/blocks/Numbers.java` writes and adds numbers the way
   Python does; `tests/test_blocks_languages.py` compares the two over thousands of numbers.

### One language's workflow with the other's steps

A run's memo may name the task queue its steps are asked for on, under `steps_queue`. Without it the steps are asked
for on the run's own task queue. This is how the tests pair the languages, and it works from the command line:

```bash
bin/temporal workflow start --type OrderWorkflow --task-queue orders-java --workflow-id order-3 \
  --memo 'steps_queue="orders"' --input '{"order_id": "order-3", "customer": "pat@example.com", "amount": 50}'
```

The workflow runs in Java and every step on a Python worker. `python/blocks/policy.py` and `java/blocks/Policy.java`
read the memo.

## Where the SDKs differ

The two SDKs do the same work in different ways. Each of these was found by a test that compared the languages, and
each is handled in one shared place.

| What | Python | Java | Where it is made the same |
|---|---|---|---|
| Names in JSON | A dataclass field is `order_id` | A field is `orderId` | `java/blocks/Connect.java` sets the converter to write `order_id` |
| A cancel | Reaches the workflow once, at the step it is waiting for; what comes after runs normally | The whole workflow stays cancelled: every later step fails at once | `Cancel.afterwards(...)` runs the undo steps apart from the cancel |
| A cancel that came through a step | The workflow ends as cancelled | The step's failure would end the workflow as failed | `Cancel.cancelled(error)` |
| A step that returns nothing | Records one empty value | A `void` method records no value, which the Python SDK does not take from every Temporal Service | The Java method is declared `Void` and returns null |
| SIGTERM | Running steps finish, and their heartbeats go on | The SDK ends the heartbeats at once, so a long step is run again elsewhere | `Work.heartbeat(...)` goes on by a direct call |
| A failure's type | The exception's class name, `CarrierUnavailableError` | The Java class name | `ApplicationFailure.newFailure(message, "CarrierUnavailableError")` |
| A refused update | `ValueError` | `IllegalArgumentException` | `Human.check` raises the failure with the type `ValueError` |
| Adding numbers | `sum()` keeps what each addition rounds away | A loop does not: the last digit differs for one list in five | `Numbers.total` |
| Writing a number | `f"{amount:,.2f}"` rounds a tie to the even digit | `String.format` rounds it up | `Numbers.money`, `Numbers.fixed`, `Numbers.significant`, `Numbers.repr` |
| A file lock | `flock` | `FileChannel.lock`, another kind of lock that `flock` does not see | Both lock `<file>.lock` with the kind Java has |
| Signals | The event loop takes them | No public way | `java/blocks/Runner.java` |

One difference cannot be made the same. A Python workflow that takes a cancel and goes on, because the cancel came
too late to stop anything, ends as completed and keeps its result. Java's SDK ends every workflow that was asked to
cancel as cancelled, whatever its code returns. So an order that is cancelled after its parcel was booked sends the
receipt and takes nothing back in both languages, and then ends as completed in Python and as cancelled in Java.
`tests/test_tour_languages.py` holds both to that.

## Writing a feature in Java

A feature's Java is in `java/<feature>/`, in the package `<feature>`. One Gradle project, `java/build.gradle`, builds
them all, and the folder is the source root, so nothing lies five folders deep.

| Python | Java | What goes in it |
|---|---|---|
| `shared.py` | `Shared.java` | The task queues, the settings, and the values as classes with public fields. `TASK_QUEUE` is Python's name with `Runner.LANGUAGE` at its end |
| `activities.py` | `Activities.java`, `ActivitiesImpl.java` | An interface that names each step as Python does, `@ActivityMethod(name = "charge_card")`, and what a worker runs for it |
| `workflows.py` | `<Name>.java`, `<Name>Impl.java` | An interface with `@WorkflowMethod(name = "<Name>")` and the signals, queries and updates under Python's names, and the workflow |
| `worker.py` | `Worker.java` | `Runner.run(Runner.options(...).parse(line), worker -> ...)`: the same options and the same lines as Python's. `Runner.With` carries what one worker sets apart: an encrypting converter, a queue that depends on another option, a version, an interceptor |
| `start.py` | `Start.java` | The same options, the same output |

Rules that keep a run the same in both languages:

- Use the shared pieces of `java/blocks/`, which mirror `python/blocks/`: `Policy` for a step's timeouts, retries and
  label; `HumanTask` to ask a person; `Cancel` on a cancel; `Work.work` and `Work.heartbeat` inside a step; `Store`
  for a stand-in system's file; `Numbers` for every number that becomes text; `Runner` and `Args` for a program.
- A step's label, a status, a result, a console line and a failure's message are the same text as in Python.
- A stand-in system's files are the ones Python uses: `Settings.state("<feature>")` finds the folder.
- A failure that Python raises as its own exception has that exception's name as its type.
- Nothing is `void` that Python returns as `None`: a step, an update or a workflow is declared `Void` and returns
  null.
- Each feature has a test file `tests/test_<feature>_languages.py` that runs it in every pairing and compares the
  histories with `asked(...)` of `tests/languages.py`.
- That file has a test server of its own, through a fixture `env` with the scope `module` made by `own_server()`. A
  test ends every run it starts. A run left open, whose worker has gone, stops the server from skipping time as soon
  as the run has a task that nobody takes, and every later test that waits for a timer then waits in real time.

## Another language

Temporal has SDKs for Go, Java, Python, TypeScript, .NET, PHP and Ruby. Each could have a folder beside `python/` and
`java/`, with a suffix for its task queues, and the three checks above would hold it to the same contract. Temporal has
no SDK for C++. A C++ program takes part as a step's work behind an activity of one of these languages, or over
Temporal's HTTP and gRPC API as a client that starts, signals and queries workflows; it cannot run a workflow.
