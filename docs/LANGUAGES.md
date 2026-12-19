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

The Java programs run on any Java from 8 on. Building them needs a JDK, 17 or newer (Gradle 9 runs on no older one); Gradle comes with the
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

### On the pages

Every address begins with a language, and the endpoints under each are the same one for one: `/python/business` and
`/java/business` are one page, `/python/api/overview` and `/java/api/overview` one call. A run started from a page
starts its workflows on that language's task queues, and the pages start, crash and stop workers of that language.
The list of languages in each page's header opens the same page under another one, so two tabs can show the two
languages side by side. A page's address without a language goes to Python's; an API call without one is Python's,
and Temporal's Web UI calls `/codec` without one. `LanguageInPath` in `demo/app.py` reads it, before any route. A part of the demo that has no Java yet says so in the run's
log, in one line, and runs in Python. `demo/languages.py` holds the list: adding a language is one more entry there.

```bash
./bin/demo test --language java       # the real demonstrations, through the pages, on workers in Java
```

The Java workers the pages start take at most `JAVA_MEMORY` of memory each (`384m` when the setting is empty).

## What is written in which language

`python -m tools.languages --write` makes this table from the code.

<!-- languages: begin (python -m tools.languages --write) -->

| Feature | Workflows | Steps | Python | Java |
| --- | --- | --- | --- | --- |
| `agent` | `CheckModelsWorkflow`, `CompareWorkflow`, `ConversationWorkflow`, `PostWorkflow` | 13 | yes | 4 workflows, 13 steps |
| `batch` | `BatchWorkflow`, `StatementWorkflow` | 2 | yes | 2 workflows, 2 steps |
| `business` | `OnboardingWorkflow`, `OrderToCashWorkflow`, `SubscriptionWorkflow` | 12 | yes | 3 workflows, 12 steps |
| `busy` | `JobWorkflow`, `QuoteWorkflow` | 2 | yes | 2 workflows, 2 steps |
| `handles` | `HandleWorkflow` | 1 | yes | 1 workflow, 1 step |
| `live` | `IncidentWorkflow`, `LiveOrderWorkflow`, `ReleaseWorkflow` | 9 | yes | 3 workflows, 9 steps |
| `n8n` | `TrialRequestWorkflow` | 4 | yes | 1 workflow, 4 steps |
| `payroll` | `PayrollWorkflow` | 2 | yes | 1 workflow, 2 steps |
| `pipeline` | `FiveStepProcess` | 5 | yes | 1 workflow, 5 steps |
| `purchase` | `PurchaseWorkflow` | 5 | yes | 1 workflow, 5 steps |
| `releases` | `InvoiceWorkflow` | 3 | yes | 1 workflow, 3 steps |
| `reports` | `ReportWorkflow` | 2 | yes | 1 workflow, 2 steps |
| `script` | `ReleaseScriptWorkflow` | 4 | yes | 1 workflow, 4 steps |
| `tickets` | `SweepWorkflow`, `TicketWorkflow` | 1 | yes | 2 workflows, 1 step |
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
| The order of names in JSON | Alphabetical | In the order of the fields | `Connect.converter()` sorts them, so both write the same bytes |
| A blocking call in a step | A cancel interrupts the `await` | The thread is blocked and hears nothing | The call runs on a second thread while the step's own thread heartbeats every 0.5 s (`java/script/ActivitiesImpl.java`, and `java/agent/Sandbox.java` for a tool in its sandbox) |
| A child workflow | Starts with the parent close policy TERMINATE and the id reuse ALLOW_DUPLICATE | Sends neither | `java/batch/BatchWorkflowImpl.java` sets both. Neither SDK hands the parent's memo to a child: both languages pass `steps_queue` on |
| A limit on open children | A semaphore and one coroutine for each child | Real threads, 600 at most for each worker | One thread, a counter and `Workflow.await` |
| Encrypted values | The failure's text is encrypted too | Only when asked | `CodecDataConverter(converter, codecs, true)`; `java/blocks/Codec.java` reads and writes what `python/blocks/codec.py` does, byte for byte |
| A patch of running code | `workflow.patched("early-discount")` writes the marker `core_patch` | `Workflow.getVersion(...)` writes the marker `Version` | Not made the same: each language replays the histories it wrote (`java/releases/Check.java`) |
| Replaying a history | The replayer is in the SDK | `WorkflowReplayer` is in a testing library | `Worker.replayWorkflowExecution` on a worker that is never started |
| A socket file | Any HTTP client | Java 8 cannot open one | gRPC's own copy of Netty (`java/blocks/SocketHttp.java`); on Linux only |
| A command line that is wrong | `usage:` and `error: …`, status 2 | `error: …`, status 2 | The same words after `error:` |
| A request that gets no answer | `httpx` sends it once | `HttpURLConnection` sends a POST a second time by itself | `sun.net.http.retryPost=false` in `java/business/Systems.java`; a test counts the requests |
| A network failure's words | `httpx`'s: `All connection attempts failed`, `ReadTimeout` | Java's exception names | `Systems.problem` writes `httpx`'s words |
| A wait with a time limit whose condition already holds | `wait_condition` returns at once | `Workflow.await(duration, …)` still records a timer | Java looks first and waits only when it must (`java/tickets/TicketWorkflowImpl.java`) |
| A retry delay of zero from a service | Left out, so the usual delay applies | Sent, so Temporal retries at once | `java/connect/Call.java` leaves a zero delay out |
| Which line runs now (the Live code page) | The paused coroutine's frame, a line of the `.py` file | The workflow thread's stack, a line of the `Impl.java` file | The same query, `code_line`; the page shows Python's source, so it keeps the Live code programs in Python for now |
| Starting afresh (continue-as-new) | The next run keeps the memo | The next run starts with no memo | `ContinueAsNewOptions.setMemo` passes `steps_queue` and the title on (`java/agent/ConversationWorkflowImpl.java`) |
| A schedule's run time limits that are not set | None is sent | `0s` is sent, which the service reads as no limit | Not made the same; `tests/test_agent_languages.py` reads `0s` as none |
| An application failure as text | `str(error)` puts the type in front: `ModelRefused: the model refused the request: …` | `getOriginalMessage()` is the message alone | `java/agent/ConversationWorkflowImpl.java` puts the type in front, so a failed post's line in the conversation is the same |
| The exit code of a program that was killed | Minus the signal: `-9` | 128 and the signal: `137` | `java/agent/Sandbox.java` gives `-9` for a tool it stopped because it printed too much |
| The bytes of a value that is named by its SHA-256 | `json.dumps(value, ensure_ascii=False)`: `, ` and `: ` between the parts, every character as it is | Jackson writes no spaces | `Text.dumps(value, false, false)` in `java/agent/Blobs.java`, so a value has the same name, and is the same file, whichever language kept it |
| A step that the worker does not have | `Activity function shop_order is not registered on this worker` | Words of its own, which also say `not registered` | Not made the same: the agent's own worker has no privileged step in either language, and `tests/test_agent_languages.py` checks both refuse one |
| Ids of steps and timers in a history | 1, 2, 3, in order | Ids the SDK makes, which code cannot set | Not made the same: Java cannot replay `tests/histories/agent-*.json`, and the test checks where it stops |
| Reading a history file | `WorkflowHistory.from_json` | `WorkflowExecutionHistory.fromJson` needs a JSON library that is not on the classpath | Protobuf's `JsonFormat` reads it (`java/agent/Check.java`) |
| Two warnings on the worker's console | Not given | A stopped worker logs a cancelled wait with its stack trace; the test server takes no worker heartbeats | `java/blocks/Connect.java` cuts both loggers to errors |

Two habits of the SDK's test server matter to the tests in Java. With automatic time skipping its clock can end years
further on than a run needed, and once it is about 292 years ahead a Java worker stops taking steps
(`ArithmeticException` in the SDK). So a test file that runs Java workers turns automatic skipping off and moves the
clock itself with `env.sleep(seconds)`. And the test server never moves a workflow task away from a worker that died,
so a test that kills a worker kills one that runs only steps.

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
- That server's clock does not skip by itself: the fixture yields inside `environment.auto_time_skipping_disabled()`,
  and a test that waits for a timer moves the clock with `await env.sleep(seconds)` (see `tests/test_purchase_languages.py`).
  `java_program`, `said_until` and `said_to_the_end` of `tests/languages.py` run a start program and read its lines.

## Another language

Temporal has SDKs for Go, Java, Python, TypeScript, .NET, PHP and Ruby. Each could have a folder beside `python/` and
`java/`, with a suffix for its task queues, and the three checks above would hold it to the same contract. Temporal has
no SDK for C++. A C++ program takes part as a step's work behind an activity of one of these languages, or over
Temporal's HTTP and gRPC API as a client that starts, signals and queries workflows; it cannot run a workflow.
