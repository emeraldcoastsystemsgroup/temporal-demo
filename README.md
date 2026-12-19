# Temporal, shown by breaking it

Press a button, kill a server in the middle of a payment, and watch the order finish with the card charged once.

This is a complete, running [Temporal](https://temporal.io) application with pages that show what it does: 15
demonstrations that each answer one question a team asks about Temporal, three business processes across seven
services in Kubernetes, network splits and power cuts with the records checked afterwards, a ticket system that
repairs the shop, a model's training run that goes back past bad data, a program whose running line is lit while you
edit it, and an AI agent whose work survives a crash. Nothing on the pages is played back. Real worker processes run against a multi-service Temporal Service in
Docker, and the buttons really kill them.

[![A worker is killed in the middle of a payment, and the order finishes](docs/tour.webp)](docs/DEMONSTRATIONS.md)

<sub>Four live runs on a clean Ubuntu 24.04 machine. The waits are shortened a little.</sub>

[Quick start](#quick-start) · [The pages](#the-pages) · [How it fits together](#how-it-fits-together) ·
[Practices the code follows](#practices-the-code-follows) · [Documentation](#documentation) · [Licence](#licence)

## Quick start

On Linux (ARM64 or x86-64, or WSL2 on Windows), with Python 3.12 or later, Docker Engine with Compose v2, 6 GB of free
memory and 10 GB of disk:

```bash
git clone https://github.com/emeraldcoastsystemsgroup/temporal-demo.git
cd temporal-demo
./bin/demo
```

It prepares everything in this folder, starts Temporal and Kubernetes in Docker, and opens http://localhost:8400. The
first run downloads several images; later runs reuse them. No account, key or settings file is needed. Only the agent
chat needs an AI model.

<details>
<summary><b>Installing what it needs on Ubuntu, and what the command does</b></summary>

```bash
sudo apt install docker.io docker-buildx docker-compose-v2 python3-venv bubblewrap curl
sudo usermod -aG docker $USER     # then sign out and in again, so that your user may use Docker
```

* Docker must run as root (rootful, the default of these packages): the Kubernetes container is privileged, which
  rootless Docker does not allow.
* These ports must be free: 7233 and 8233 (Temporal), 5678 (n8n), 3300 (tickets), 26443 (Kubernetes) and 8400 (these
  pages).
  `./bin/demo` says which one is taken when one is.
* The chat also needs bubblewrap and, on Ubuntu 24.04 or later, an
  [AppArmor profile](docs/AGENT.md#let-bubblewrap-make-its-sandbox) for it. Without them the chat is off and says why.
* `./bin/demo` creates `.venv`, installs the pinned Python libraries, and downloads the pinned Temporal CLI, checked by
  its SHA-256. `DEMO_PYTHON=python3.12 ./bin/demo` selects another Python.
* macOS needs a Linux virtual machine: the demonstrations use Linux process controls and a Linux sandbox.

</details>

```bash
./bin/demo status          # is everything up?
./bin/demo stop            # stop the pages and Kubernetes; keep Temporal and all data
./bin/demo check           # lint, strict types and every test; no Docker
./bin/demo test            # run the real crash, retry, approval, versioning, replay and encryption demonstrations
./bin/demo test --business # also kill the services and workers in Kubernetes, and compare every system's records
```

[What has been checked, and on what](docs/VALIDATION.md).

## The pages

### Live code: the running line is lit

![An incident: the model advises, plain code checks the advice, and a person decides](docs/live-code.webp)

A program on the left, its time on the right. Save a change to the file while it runs: the page starts a worker with
the new code, and the run carries on. The programs are an order, a release that deploys and rolls back a real service
in Kubernetes, and an incident in which a model may only advise. [More](docs/LIVE_CODE.md)

### Demonstrations: one question each

![A purchase request paused for a manager's decision](docs/dashboard.webp)

What happens if a server dies in the middle of a payment? What if a system we call is down? Can we change the code
while processes run? Can Temporal read our data? Does it replace cron? Each one runs for real and says what to look
at. [All 15](docs/DEMONSTRATIONS.md)

### Business processes: five databases, no shared transaction

![An order across five systems, in Kubernetes and beside it](docs/business.webp)

Order to cash, customer onboarding and subscription billing, across seven services that each keep their own database.
Lose a reply, kill a service, replace every pod in the middle, take the finance system offline: after every run the
page asks each system what it holds, and the run fails if they do not agree.
[The processes, the faults and Kubernetes](docs/BUSINESS.md)

The same page puts Temporal around software that has never heard of it: the real n8n, and an ordinary Python script.

### Distributed systems: split the network, cut the power

![120 orders at once: the queue and the worker pods, second by second](docs/distributed.webp)

Drop every packet between the workers and Temporal. Kill the database with `kill -9`. Send 120 orders at once, let a
big customer crowd a small one, call a partner that takes five requests a second. Each run measures what happened and
checks that nothing was lost or done twice. [The five runs, and what each one teaches](docs/DISTRIBUTED.md)

### Integrations: a ticket that works on itself

![A ticket worked on by a workflow, and the products that can be attached](docs/integrations.webp)

A customer opens a ticket in a real ticket system. A workflow finds the cause, asks in the ticket, takes the answer
from the ticket, repairs the shop and closes it. The connector reads a product's own description of its API, so every
operation of Gitea, Jira, GitHub, PagerDuty or Argo Workflows is a step, without code for each.
[How it is attached, and what happens when webhooks get lost](docs/INTEGRATIONS.md)

### Training: a run that goes back past bad data

![A training run that went back when its data was corrected, with the table and the run's record beside it](docs/training.webp)

A LoRA adapter for a language model, trained from a Delta Lake table with a checkpoint every few steps. Put junk into
the data, correct the table in the middle of the run, take rows out that it has trained on, kill the trainer: the run
goes back to the last checkpoint that never saw the rows, trains on, and ends on the same adapter, to the last bit, as
a run that never had the problem. A small trainer takes the same steps without a graphics card, and the page uses it
until a setting names the Python for the card. The workflow is there again in TypeScript and in Java, calling the
same Python steps and ending on the same adapter.
[What the table keeps, what the run adds, and what was measured](docs/TRAINING.md)

### Agent chat: an agent that survives a crash

![The agent asks before it places an order](docs/agent-chat.webp)

An agent whose loop is a workflow: each model call and each tool is an activity, so a crash repeats only the step it
cut off, and a model that is down is retried by Temporal's policy. Its tools run in a sandbox without a network, an
order waits for a person and runs on a task queue of its own, and the context is kept beside the history, which holds a
reference to it. [The chat, the sandbox and the models](docs/AGENT.md)

### Performance: where the time went

![Where the time of one post went, and the same inputs run again](docs/performance.webp)

Read back from Temporal's own record: the model reading, the model writing, the tools, the person. The same recorded
inputs can be sent to another model and compared. [More](docs/PERFORMANCE.md)

### Process monitor: any workflow, drawn from its history

![The process monitor: one workflow's steps, waits and decisions](docs/process-monitor.webp)

One component draws any workflow's steps, loops, branches, waits and decisions, with a button for each choice a person
has. [How to reuse it](docs/DEVELOPMENT.md#reusable-pieces)

Each page's address begins with the language whose workers carry out what it starts: `/python/business` and
`/java/business` are the same page. An address without one, such as `/business`, opens Python's.

| Page | Address |
|---|---|
| Live code | http://localhost:8400/python/ (`?program=release` or `?program=incident` opens that program) |
| Demonstrations | http://localhost:8400/python/demonstrations |
| Business processes | http://localhost:8400/python/business |
| Distributed systems | http://localhost:8400/python/distributed |
| Integrations | http://localhost:8400/python/integrations |
| Training | http://localhost:8400/python/training |
| Agent chat | http://localhost:8400/python/chat |
| Performance | http://localhost:8400/python/performance |
| Process monitor | http://localhost:8400/python/watch (`?id=<workflow id>` opens one process) |
| Temporal Web UI | http://localhost:8233 |
| n8n | http://localhost:5678 (`demo@example.com`, password `temporal-demo`; only this computer can open it) |
| Tickets (Gitea) | http://localhost:3300 (`demo` or `sam`, password `temporal-demo`; only this computer can open it) |

### What is real, and what is pretend

Temporal, Kubernetes, PostgreSQL, n8n, the ticket system, the agent, the Delta Lake table, the model that is trained,
the workers and every crash are real. The bank, the warehouse, the
carrier and the other companies' systems are small services written for this project: they answer over HTTP, keep their
own databases and can be told to misbehave. No money moves and no email is sent.

## How it fits together

```
 Browser ──► demo (FastAPI, :8400) ──► Temporal client ──► Temporal Service (Docker, :7233)
                 │                                           Frontend · History · Matching · Worker
                 │ starts, crashes, drains, scales                     │
                 ▼                                                     │ PostgreSQL: every
          worker processes  ◄──────────── poll their task queues ──────┘ workflow's event history
          run the workflow code and call the outside systems:
          the bank, the warehouse, the carrier, the AI model
```

The Temporal Service never runs application code and never connects in. Workers connect out, ask a task queue for
work, run it and report results; the service records each result as an event and keeps the timers, retries and
queues. That split is why a worker can die at any moment without losing work.

The pages listen on 127.0.0.1 only. They answer only at `localhost` or `127.0.0.1` with their port, and refuse a change
(a POST) that another web site sends through your browser; Temporal's Web UI may use the codec routes
(`demo/app.py`, `refusal`).

## Practices the code follows

- **Workflows are deterministic.** No clock, randomness, network or files in workflow code; all of that is in
  activities.
- **Recorded histories guard running workflows.** `tests/histories/` holds a history of each workflow that waits for
  people or other systems, recorded by version 1.0.0 of this code; `tests/test_histories.py` replays them against the
  code as it is, so a change that would break a workflow already running, such as a step added, removed or moved,
  fails a test. Record them again when a version is released, and keep the older ones
  ([how](docs/DEVELOPMENT.md#checks)).
- **Activities are idempotent.** Each may run more than once; the charge and refund use the order id as an
  idempotency key, the way payment APIs do.
- **A saga undoes on a cancel too.** A cancelled order releases its stock and refunds its card before it ends as
  cancelled. `python/blocks/cancel.py` makes sure of two things: the undo starts only after a running step has stopped,
  and a step that finishes before it hears of the cancel does not make the order forget it. Once the parcel has gone, a
  cancel takes nothing back.
- **Every step has a timeout and a heartbeat.** A 3-second heartbeat timeout notices a dead worker quickly;
  heartbeats are also how cancellation reaches running code. On Temporal Cloud each heartbeat that reaches the service
  is a billed action, so use a timeout this short only where noticing in seconds is worth it.
- **Retries are policy, not loops.** One `RetryPolicy` in `python/blocks/policy.py`, enforced by the service.
- **People answer through updates.** An update returns a result and can be validated, so a refused decision never
  reaches the history.
- **Business keys are workflow ids.** `order-1042` is both the workflow id and the bank's idempotency key.
- **One task queue for each kind of worker.** A step goes to the queue of the workers that can do it: the ones with
  the payment key, or the one behind the firewall. A queue's backlog shows where the work waits.
- **Workers shut down gracefully.** On SIGTERM a worker stops polling and gives running steps time to finish; a short
  sticky-queue timeout lets another worker take over a dead worker's cached workflows in 3 s.
- **Workflow code is checked against real histories before release.** `python/releases/check.py` does it for a running
  process; a build would do it for a sample of them.
- **Long-lived workflows continue as new.** A conversation and a subscription start a fresh run when Temporal
  suggests it, between two posts or two months, so their histories stay short. One value is limited to 2 MB, so the
  agent's context, which only grows, is kept beside the history, and the history holds a reference to it (see
  [The agent chat](docs/AGENT.md)).
- **Updates finish before a workflow does.** A subscription that ends waits for the updates it accepted, and refuses
  new ones.
- **One connection setting for every environment.** `localhost:7233` by default; Temporal Cloud when
  `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE` and `TEMPORAL_API_KEY` are set. No code changes.

## Documentation

| Document | What it is for |
|---|---|
| [A guided tour](docs/TOUR.md) | Temporal from the command line in about an hour, step by step, with what you should see |
| [Live code](docs/LIVE_CODE.md) | The three programs, and what the page lets you break |
| [The demonstrations](docs/DEMONSTRATIONS.md) | All 15 questions and what each run shows; reading encrypted data in the Web UI |
| [Business processes](docs/BUSINESS.md) | The processes, the services and their faults, Kubernetes, n8n and scripts |
| [Distributed systems](docs/DISTRIBUTED.md) | A split network, a power cut, a rush, fairness and limits: what was measured, and what it teaches |
| [Integrations](docs/INTEGRATIONS.md) | Tickets worked on by a workflow, and the connector that reads a product's own API description |
| [The agent chat](docs/AGENT.md) | The loop as a workflow, a person's say, the large values, the sandbox and the models |
| [An agent's data, by handle](docs/HANDLES.md) | Each agent's data readable only by its own worker, the history holding only handles, and keys rotated by epoch; what it does not do |
| [Performance](docs/PERFORMANCE.md) | Where the time goes, comparing models, choosing the default |
| [A training run that can go back](docs/TRAINING.md) | A LoRA on a small language model, trained from a Delta Lake table with checkpoints: what the table keeps, what the run adds, the page, and what was measured |
| [One demo, two languages](docs/LANGUAGES.md) | The workflows and steps in Python and in Java: how to run either, what is written so far, how the two are kept the same, and where the SDKs differ |
| [Working on the code](docs/DEVELOPMENT.md) | Every folder, the reusable pieces, the commands, the conventions and the checks |
| [When something looks wrong](docs/TROUBLESHOOTING.md) | What you see, why, and what to do |
| [What has been checked](docs/VALIDATION.md) | Every check, the machine it ran on, and its result |

Where to start reading the code: [`python/tour/workflows.py`](python/tour/workflows.py) is the order,
[`python/blocks/`](python/blocks) holds the pieces every workflow shares, and
[`tests/test_histories.py`](tests/test_histories.py) replays recorded histories against the code as it is. The same
order in Java is [`java/tour/OrderWorkflowImpl.java`](java/tour/OrderWorkflowImpl.java).

## Licence

[Apache License 2.0](LICENSE). Copyright 2026 Roger Murphy. In `cluster/`, the two scripts and the settings
file come from Temporal's [samples-server](https://github.com/temporalio/samples-server), and the compose file is
adapted from it; they keep Temporal's [MIT licence](cluster/LICENSE).

This is an independent project. It is not affiliated with or endorsed by Temporal Technologies. Temporal is their
trademark.
