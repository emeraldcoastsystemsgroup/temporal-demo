# A guided tour of Temporal, hands-on

Each step below was run as written, and what it printed is shown. It uses the cluster in `cluster/` and the
order application in `python/tour/`; the [README](../README.md) says how to install both.

**How to use this file:** read sections 1 and 2 (10 minutes), then do the tour in section 4 (about an hour) with the
Web UI open beside it. Every story in the tour can also be run at the push of a button from the demo dashboard
(`python -m demo`, http://127.0.0.1:8400).

---

## 1. What Temporal is

A business process is rarely one call. "Take an order" is: charge the card, reserve stock, maybe wait for a manager,
ship, send a receipt. Each step calls a different system, and any of them can be slow or down. The program running the
process can itself crash or be redeployed halfway through.

Teams usually handle that with plumbing: a status column in a database, message queues between steps, retry loops,
a nightly job that looks for stuck rows, and code to undo half-finished work. That plumbing is most of the code and
most of the bugs.

**Temporal lets you write the process as one ordinary function and makes that function survive failure.** Its name
for this is *durable execution*. You write:

```python
await charge_card(order)
await reserve_stock(order)
await wait_for_approval(days=7)
await ship(order)
```

Temporal records the result of every step as it happens. If the program dies after `reserve_stock`, another copy
picks the process up at the wait: the card is not charged again and nothing is lost. A wait of seven days costs
nothing while it waits.

The words Temporal uses:

| Word | What it is | In this folder |
|---|---|---|
| **Workflow** | The process, as code. It decides what happens next. It must be deterministic (see section 2). | `python/tour/workflows.py` |
| **Activity** | One step that touches the outside world: an API call, a database write, an LLM call. It may fail and be retried. | `python/tour/activities.py` |
| **Worker** | Your program that runs workflow and activity code. You host it. | `python/tour/worker.py` |
| **Task queue** | A named queue inside Temporal. Workflows are started on it and workers poll it. | `orders` |
| **Event history** | The recorded list of everything that happened to one workflow. It is the source of truth. | the **Event History** tab in the Web UI |
| **Temporal Service** | The server that stores histories, runs timers and hands out tasks. It never runs your code. | the Docker containers |
| **Namespace** | A separate space for one team or environment, with its own workflows and limits. | `default` |
| **Signal, Query, Update** | Send a message to a running workflow; read its state; do both with an answer. | `approve`, `reject`, `status` |

---

## 2. How it works

```
 YOUR SIDE (you run these)                        TEMPORAL SERVICE (here: Docker; or Temporal Cloud)

 tour.start, the CLI, the Web UI
   start / signal / query  ───────────────────►   Frontend   localhost:7233   the one door, a gRPC API
                                                     │
 tour.worker                                      Matching    holds the task queues, hands each task to a polling worker
   asks "any work on 'orders'?"  ─────────────►      │
   runs OrderWorkflow and the activities          History     owns every workflow: its events, its timers (4 shards here)
   reports each result back      ─────────────►      │
                                                  PostgreSQL  where every event history is stored
                                                  Worker      Temporal's own background jobs (not your workers)
```

Three things in that picture matter to any team that runs processes on it:

1. **The service never runs your code and never connects in to you.** Workers connect *out* to the Frontend and ask
   for work. Code and data stay in your network. Inputs and results can be encrypted
   before they leave it, so the service stores bytes it cannot read.
2. **Workers are stateless.** All state is in the service's database. That is why a worker can die and any other
   worker can carry on.
3. **Scaling has two halves.** You scale workers (more processes polling the queue). The service scales
   itself: more History, Matching and Frontend processes, with workflows spread over shards. On Temporal Cloud the
   second half is Temporal's job.

**One step, end to end** (you'll see exactly this in step 1 of the tour):

1. `tour.start` calls the Frontend: "start OrderWorkflow with this order". History writes event 1,
   `WorkflowExecutionStarted`, and creates a **workflow task**. Matching puts it on the `orders` queue.
2. A worker polling `orders` gets it and runs the workflow function until it reaches the first `await` of an activity.
   It answers: "schedule `charge_card`".
3. History records `ActivityTaskScheduled`. Matching queues an **activity task**. A worker takes it, runs the
   function, and reports the result. History records `ActivityTaskCompleted`.
4. That creates a new workflow task. The workflow function carries on to the next step. Repeat until it returns.

**Replay, and the one rule.** When a different worker has to continue a workflow, it runs the workflow function again
from the top. Each time the code asks for a step that history already has a result for, it gets the recorded result
instead of running the step. That rebuilds the function's variables exactly, and it then continues with new work.
This only works if the function takes the same path every time, so workflow code must be **deterministic**: no
clock, no random numbers, no network or file access. Those go in activities. (Temporal provides safe versions of
time, sleep and random for workflow code.)

**Activities run at least once.** If a worker dies in the middle of an activity, Temporal cannot know how far it got,
so it runs the activity again. Each activity must be safe to repeat. Step 2 of the tour shows this with a card charge.

---

## 3. What is installed

| What | Where | Version |
|---|---|---|
| Temporal CLI | `bin/temporal`, installed by `./bin/setup` | 1.10.2 |
| A real Temporal Service: PostgreSQL, the four server roles in separate containers, the Web UI | `cluster/docker-compose.yml` | Server 1.32.3, UI 2.56.4, PostgreSQL 16 |
| Python SDK | `.venv/` | `temporalio` 1.38.0, Python 3.12 or later |
| The order application for the tour | `python/tour/` | |

The cluster uses about 250 MB of memory. It publishes two ports, on this computer only: **7233** (gRPC) and
**8233** (Web UI). After a reboot, run `bin/cluster up`.

```bash
cd temporal-demo
bin/cluster status      # what is running
bin/cluster up          # start it
bin/cluster stop        # stop it; every workflow is kept in PostgreSQL
bin/cluster logs history   # follow one service's log (history, matching, frontend, worker, ui)
bin/cluster wipe        # delete the database and start over with an empty cluster
```

**The Web UI:** http://localhost:8233

To set this up on another computer, from the clone's folder:

```bash
./bin/setup             # .venv with the pinned libraries, and the Temporal CLI checked against its published checksum
bin/cluster up          # the cluster (needs Docker)
```

There is also a one-file version for a laptop: `bin/temporal server start-dev` runs the whole service in one process with
the same ports. It is what every Temporal tutorial starts with. Stop the cluster first (`bin/cluster stop`), because
both use 7233 and 8233.

---

## 4. The tour (about an hour)

Open http://localhost:8233 in the browser. In VS Code open **two terminals** and run this in each:

```bash
cd temporal-demo && source .venv/bin/activate
```

Call them **terminal A** (the worker) and **terminal B** (commands).

Read `python/tour/workflows.py` first. It is about 150 lines, a third of them comments, and it is the whole order
process.

Order ids count up (`order-1001`, `order-1002`, ...); the number is kept in `python/tour/state/next-order`. The ids
below are examples: use the id that `tour.start` prints.

### Step 1. Run one order and read its history (10 min)

Terminal A, start a worker and leave it running:

```bash
python -m tour.worker
```

Terminal B, place a $50 order:

```bash
python -m tour.start
```

**You should see:** terminal A prints four lines about five seconds apart (`charge_card`, `reserve_stock`,
`ship_order`, `send_receipt`). Terminal B prints `result: order order-1009 shipped, tracking TRK-…`.

In the Web UI, press **Workflows** in the left menu and click the order's id.

- The **Timeline** tab draws each activity as a bar.
- The **Event History** tab lists about 29 events. Read them from the bottom: `Workflow Execution Started`, then for
  each step `Activity Task Scheduled`, `Started`, `Completed`, with a `Workflow Task` trio between steps. That trio is
  the worker running your workflow function to decide the next step. Click any event to see its input or result.

The same history from the CLI:

```bash
bin/temporal workflow show --workflow-id order-1009
```

**What it means:** that list is the workflow. The function in `workflows.py` is only how to produce it and how to
continue from it.

### Step 2. Kill the worker in the middle of an order (10 min)

Terminal B:

```bash
python -m tour.start --no-wait
```

Watch terminal A. When it prints the `reserve_stock` line, **press Ctrl-C in terminal A**. In this lab Ctrl-C kills the
worker instantly, like pulling the plug.

Now nothing is running your code. In the Web UI open the order: it still says **Running**. Open the
**Pending Activities** tab: `reserve_stock`, attempt 1, started by `w1`. Temporal does not yet know the worker died.

Wait a few seconds and refresh. It now shows **attempt 2** and the last failure `activity Heartbeat timeout`. A
running step reports "still alive" (a heartbeat): the code calls `heartbeat()` every half second, and the SDK passes
one to the service at most every 2.4 s, 80% of the 3-second heartbeat timeout. After 3 seconds without one the
service decides the worker is gone and schedules the step again. Without heartbeats it would wait for the step's whole
`start_to_close_timeout`.

Start the worker again in terminal A:

```bash
python -m tour.worker
```

**You should see:** `reserve_stock … (attempt 2)`, then `ship_order`, then `send_receipt`. **There is no second
`charge_card` line.** The new worker replayed the history, took the recorded result of the charge, and continued.
On the **Timeline** tab the `reserve_stock` bar carries a retry mark with a 2.

Do it once more, and this time press Ctrl-C while `charge_card` is running. After the restart the line reads
`bank already has this charge, no second charge`. The activity did run twice. The bank refused the duplicate because
the activity sent the order id as an idempotency key. Look at `charge_card` in `python/tour/activities.py`, and at the
bank's record:

```bash
cat python/tour/state/ledger.json
```

**What it means:** workflows are exactly-once in effect. Activities are at-least-once, so they must be safe to
repeat. Every design review of a process should cover this.

### Step 3. A downstream outage (5 min)

Make the carrier's API fail, then place an order (terminal B):

```bash
touch python/tour/state/carrier-down
python -m tour.start --no-wait
```

Terminal A prints `carrier API is down: 503` again and again, each time a little later: 1 s, 2 s, 4 s, 8 s, then every
10 s. That is the retry policy in `python/blocks/policy.py`, which `workflows.py` gives each step. In the Web UI the order's **Pending Activities** tab shows the
attempt count, the error with its stack trace, and when the next attempt is due.

Ask the workflow where it is:

```bash
bin/temporal workflow query --workflow-id order-1012 --type status
```

It answers `"shipping"`. A query is answered by a worker: from the workflow it keeps in memory, or, when it has
none, by replaying the history to rebuild the workflow's state. With no worker running a query fails with `no poller seen for task queue`, while `describe` still works,
because the service answers that from its own records. Now end the outage:

```bash
rm python/tour/state/carrier-down
```

**You should see:** the next attempt succeeds and the order completes. Nobody restarted anything and no order was
lost or duplicated.

**What it means:** an outage in someone else's system becomes a pause. On Temporal Cloud each retry is a billed
Action, so retry policies are also a cost setting
([cost optimization](https://docs.temporal.io/best-practices/cost-optimization)).

### Step 4. Wait for a person: signals, a timer, and undo (10 min)

An order of $1,000 or more waits for approval. Start one with a long limit (terminal B):

```bash
python -m tour.start --amount 5000 --no-wait --approval-timeout 3600
```

In the Web UI open it. It says **Running**. The newest event is `Timer Started`, one hour. The timer is a row in
PostgreSQL; no process is sitting in a `sleep`. Stop every worker, or the whole cluster, and start them again: the
order is still waiting, and the timer is still counting.

Approve it (terminal B, with the id `tour.start` printed):

```bash
bin/temporal workflow signal --workflow-id order-1040 --name approve
```

Or in the Web UI: **More Actions**, then **Send a Signal**, with the signal name `approve`.

**You should see:** terminal A ships the order within a second.

Now the other two endings. Reject one:

```bash
python -m tour.start --amount 2500 --no-wait
bin/temporal workflow signal --workflow-id order-1041 --name reject --input '"customer changed their mind"'
```

The signal may come while the card is still being charged: the order keeps it, and applies it when it reaches the
approval. Terminal A prints `release_stock` and `refund_card`, and the order ends with `cancelled: rejected (customer
changed their mind)`: the workflow undoes its earlier steps in reverse order. That is the **saga** pattern, and in
Temporal it is an `if` and the undo steps.

Cancel one while it waits:

```bash
python -m tour.start --amount 3000 --no-wait --approval-timeout 3600
bin/temporal workflow cancel --workflow-id order-1042
```

It releases the stock and refunds the card, then ends as **Canceled**. A cancel is a request the workflow sees, so it
can take back what it did; `terminate` would end it at once, with nothing undone.

Let one run out of time (a 20-second limit instead of days):

```bash
python -m tour.start --amount 1200 --approval-timeout 20
```

After 20 seconds it refunds by itself and ends with `cancelled: nobody approved in time`.

**What it means:** "wait for a human" and "wait 30 days" are the same line of code, and they survive restarts. This
is why Temporal fits AI agents: an agent loop is model calls and tool calls (activities that fail and retry) with
waits for human approval between them. The [agent chat](AGENT.md) asks a person the same way before it orders.

### Step 5. Scale (10 min)

Start 300 small orders at once (terminal B). Each is four activities of 0.3 seconds.

```bash
python -m tour.load
```

The worker in terminal A runs 5 activities at a time, so it falls behind. While it runs, open a third terminal
(`cd temporal-demo`) and look at the queue:

```bash
bin/temporal task-queue describe --task-queue orders
```

**You should see** an `ApproximateBacklogCount` in the hundreds for the `activity` row, a growing
`ApproximateBacklogAge`, and one poller, `w1`. One worker runs at most 5 steps of 0.3 s at a time, about 16
activities a second: the run took **78 seconds, 15 activities a second.**

Now add three more workers. Open three more terminals, and in each:

```bash
cd temporal-demo && source .venv/bin/activate && python -m tour.worker --name w2
```

(use `w3` and `w4` for the others). Run `python -m tour.load` again: **20 seconds, 60 activities a second**, near
four times the limit of one worker. `bin/temporal task-queue describe` now lists four pollers. The **Workers** page in the Web UI's left menu lists
them too.

**What it means:** workers scale sideways with no coordination, because the queue is in the service. The first
question when processes are slow is "how long do tasks wait in the queue before a worker starts them?".
That is the *schedule-to-start* time. If it grows, add workers or give each more slots (`--slots 20`). If workers are
idle and the backlog still grows, the limit is on the service side: on Cloud, the Namespace's Actions-per-second
limit.

Stop the three extra workers with Ctrl-C when you are done.

### Step 6. Look inside the service (10 min)

The service is four programs and a database:

```bash
bin/cluster status
```

| Container | Role |
|---|---|
| `temporal-frontend` | The API. Checks, rate-limits and routes every request. |
| `temporal-history` | Owns the workflows. Writes events, fires timers, creates tasks. Workflows are spread over shards. |
| `temporal-matching` | Holds the task queues and matches tasks to polling workers. |
| `temporal-worker` | Temporal's own internal workflows (cleanup after retention, batch jobs). |
| `temporal-postgresql` | Two databases: `temporal` (histories, state) and `temporal_visibility` (the searchable list of workflows). |

Look at what the service knows about itself, and at the tables:

```bash
bin/temporal operator cluster describe
bin/temporal operator namespace describe -n default
docker exec temporal-postgresql psql -U temporal -d temporal -c "select shard_id, count(*) as workflows from executions group by shard_id order by shard_id"
```

The last one shows your orders spread over **4 shards**. The shard count is chosen when a self-hosted cluster is
created and cannot be changed afterwards
([Temporal Server](https://docs.temporal.io/temporal-service/temporal-server)). Picking it, and sizing the four
services and the database, is work that Temporal Cloud does instead.

Now break it. Start an order that waits, stop the History service, try to read the order, and start History again:

```bash
python -m tour.start --amount 5000 --no-wait
docker stop temporal-history
bin/temporal workflow describe --workflow-id order-1015      # fails after about 10 seconds: nobody owns the workflows
docker start temporal-history
bin/temporal workflow query --workflow-id order-1015 --type status      # "waiting for approval": nothing was lost
```

The search behind the Web UI's filter box is available from the CLI too:

```bash
bin/temporal workflow list --query "ExecutionStatus='Running'"
bin/temporal workflow count --query "WorkflowType='OrderWorkflow'"
```

**What it means:** every piece except the database is stateless and can be restarted or multiplied. The database is
the hard part to run. In production a self-hosted service has several of each role and a replicated database.

---

### Extra: wrap five existing APIs (`python/pipeline/`)

The smallest real shape: `python/pipeline/processes.py` stands for five APIs you already have and knows nothing about
Temporal. `python/pipeline/activities.py` wraps each in `@activity.defn` and one line. `python/pipeline/workflow.py`
chains them (`step2_data = await workflow.execute_activity(activities.step1, initial_data, ...)`).

```bash
python -m pipeline.worker          # terminal A
python -m pipeline.start acme      # terminal B: about 5 s, prints the final dict
```

Tested: a worker killed with `kill -9` during step 4 left steps 1 to 3 run once; a new worker ran step 4 as attempt 2
after the 30 s timeout, then step 5. The id `contract-acme` blocks a second start only while the first run is still
running; once it has finished, the default lets the same id start again (tested: two completed `contract-rehearse`
runs).

## 5. Temporal Cloud

Temporal Cloud is this same service run by Temporal. The worker and workflow code does not change. Three connection
settings change: the address, the Namespace, and a credential (an API key or an mTLS certificate).
`python/tour/shared.py` already reads them from `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE` and `TEMPORAL_API_KEY`.
**Not run in this tour:** it needs a Temporal Cloud account.

What a team stops doing on Cloud: running and upgrading four services, choosing a shard count, running a highly
available database and a search store, capacity planning, and being on call for it.

What it costs, read on 2026-12-17:

| | | Source |
|---|---|---|
| Unit of billing | **Actions**: a workflow start, each activity attempt, a heartbeat that reaches the service, a timer, a signal, a query and so on. Plus storage. | [Actions](https://docs.temporal.io/cloud/actions) |
| List price | $50 per million Actions for the first 5 million, falling in tiers to $25 | [Pricing](https://docs.temporal.io/cloud/pricing) |
| Default limit | 500 Actions per second per Namespace; on-demand capacity scales above that | [Limits](https://docs.temporal.io/cloud/limits) |
| New account | $150 of credits for 90 days, no base fee on pay-as-you-go | [temporal.io/pricing](https://temporal.io/pricing) |
| High availability | A replica in the same region, another region or another cloud: 2x the Action and storage price, 99.99% SLA (99.9% without it) | [Pricing](https://docs.temporal.io/cloud/pricing), [SLA](https://temporal.io/sla) |

Count the Actions in what you ran. A plain order is 1 workflow start and 4 activities. Its activities also heartbeat,
and each heartbeat that reaches the service is an Action ([Actions](https://docs.temporal.io/cloud/actions)). The code
calls `heartbeat()` every half second (`python/blocks/work.py`); the SDK passes at most one to the service per 2.4 s,
80% of the 3-second heartbeat timeout (`python/blocks/policy.py`). Assuming it sends the first at once and then one per
2.4 s, a 5-second step sends 3 and the 1-second receipt 1: 10 heartbeats. So a plain order in this tour is about 15
Actions, not 5. An order that waits for approval adds 1 timer and 1 signal; each retry in step 3 adds 1. At the list
price a million plain orders is about 15 million Actions: 5 million at $50, 5 million at $45 and 5 million at $40 per
million, about $675. The 3-second heartbeat timeout is for this demonstration, where a crash should show in seconds; for
steps this short a longer timeout, or none, would remove most of those Actions.

---

## 6. Commands worth knowing by heart

```bash
bin/temporal workflow list                                  # recent workflows
bin/temporal workflow describe --workflow-id ID             # status, pending activities, retries
bin/temporal workflow show --workflow-id ID                 # the event history
bin/temporal workflow signal --workflow-id ID --name NAME   # send a signal
bin/temporal workflow query --workflow-id ID --type status  # read state
bin/temporal workflow terminate --workflow-id ID            # stop one for good
bin/temporal task-queue describe --task-queue orders        # backlog and pollers
bin/temporal operator namespace create -n NAME --retention 3d
bin/temporal server start-dev                               # the one-process service for a laptop
```
