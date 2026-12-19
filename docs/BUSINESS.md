# Business processes across services

[Back to the front page](../README.md)

![An order across five systems, in Kubernetes and beside it](business.webp)

http://127.0.0.1:8400/business runs three standard processes end to end across seven systems. Each system is a small
service with its own database. Six run in Kubernetes (k3s in a container, `bin/k3s up`). The seventh, the finance
system, runs outside it, as if behind a firewall.

| Process | Steps |
|---|---|
| **Order to cash** (`python/business/order_to_cash.py`) | Reserve the stock, charge the card, book the parcel, wait for the carrier's message, post the invoice, tell the customer. A refusal undoes what was done, newest first |
| **Customer onboarding** (`python/business/onboarding.py`) | An identity check and a sanctions check side by side, reminders while documents are missing, a person's review when the match is unclear, then the customer and finance records |
| **Subscription billing** (`python/business/subscription.py`) | One workflow for as long as the customer stays: charge, invoice, wait a month; change the plan, the card, or cancel while it runs |

After every run the page asks each system what it holds about the process, and the run fails if they do not agree.

**Where it is** shows the process of the run being watched as a map of boxes, the steps still ahead included. The
first row is the way a run goes when all is well; the rows below are the other ways, such as taking back what was done.
A box's colour says how the run went there: green done, blue (pulsing) the step that runs now, purple paused (waiting
for a message, for time or for a person), amber being tried again, red failed, dark stopped by a cancel, an outline
still ahead, dashed not taken. The Process monitor shows the same map above any business process's timeline. The maps
are in `demo/maps.py`; a box finds its steps by their labels, which are the same in Python and in Java, so one map
serves runs in either language.

| # | Question | What the run shows |
|---|---|---|
| 1 | Can one order run across five systems? | One workflow, five databases, no shared transaction |
| 2 | How do we open a customer when half the work is waiting? | Parallel checks, a message that comes later, reminders, a review |
| 3 | Can a process run for years? | A subscription with months of 6 s, changed while it runs |
| 4 | What if the payment went through, but the answer was lost? | Two answers lost, three requests, one charge |
| 5 | What if the last system says no? | The carrier refuses after the charge: refund, then restock |
| 6 | What if a service is down? | A service killed with `kill -9`, or with no pods at all; the order waits for it |
| 7 | What if every worker dies, or we release in the middle? | Both worker pods killed while an order waits; all pods replaced while six orders run |
| 8 | What about a system behind a firewall, that is offline? | The finance worker is off; the invoice waits in its queue until it is back |
| 9 | What if a message arrives twice, or never? | Twice counts once; without one, the workflow asks |
| 10 | Can a script we already have survive a crash? | An ordinary release script, unchanged, killed in the middle of its loop |
| 11 | Can Temporal protect a workflow tool we already have? | The real n8n, as it comes, hands the request to Temporal with its own nodes; n8n and the worker killed in the middle, and the same kill without Temporal |
| 12 | What changes when the YAML says 4 workers instead of 1? | 40 orders shipped in 24 s with one pod and 5 s with four. The invoices take as long as before: the finance system takes one at a time |
| 13 | Does all of it still work? | **Run every test**: these, and the ones of [Distributed systems](DISTRIBUTED.md) and [Integrations](INTEGRATIONS.md): 23 tests, one after another, in about six minutes |

## Where the workers run

The same program (`python/business/worker.py`) runs in three roles, each on its own task queue:

| Worker | Where | Why it is separate |
|---|---|---|
| `general-worker` | Kubernetes, as many pods as `replicas` in `k3s/workers.yaml` says | Runs the workflows and every step that needs nothing special |
| `payments-worker` | Kubernetes, one pod | The only worker that has the payment provider's key |
| Finance worker | This computer, beside the finance system | The only one that can reach it. It connects out to Temporal, so the firewall stays closed, and it takes one step at a time |

The same roles are written in Java (`java/business/Worker.java`). In Kubernetes they are `general-worker-java` and
`payments-worker-java` (`k3s/workers-java.yaml`, image `k3s/java.Dockerfile`), on the same task queues with `-java` at
the end. With Java chosen on the page, a business process runs on them. A Java pod takes 200 to 230 MB, a Python one
less than 100 MB. With `n8n-worker-java` (below), the four Java pods take about 0.9 GB of the cluster's 4 GB.

## The services and their faults

The services (`services/`) answer over HTTP, and keep the answer to each request under its `Idempotency-Key`, so a
repeated request gets the same answer and does nothing twice. Messages such as "delivered" are stored in the same
transaction as the change that caused them and sent afterwards. Each service can be told to misbehave
(`POST /faults`): be down, lose its replies, send a message twice, or lose it.

## The k3s cluster

```bash
bin/k3s up                 # start it and deploy everything; the first time copies n8n in, about 1.3 GB
bin/k3s deploy             # after changing code or YAML: build both images, Python's and Java's, and roll them out
bin/k3s status             # the pods
bin/k3s logs payments      # follow one
bin/k3s kubectl get all -n business
bin/k3s stop               # `up` brings it back with its databases; `wipe` removes them
```

It is one container with at most 4 GB of memory. `kubectl` runs inside it, so these commands cannot reach any other
cluster. The business page uses an account limited to the `business` namespace (`k3s/cluster.yaml`). It has no access
to Secret objects. It may scale only the deployments the page scales, and change the pod template of one deployment,
`general-worker`, which is how the page releases it. In Kubernetes, whoever may change a pod template can start a pod
that reads the namespace's secrets, so treat this account as able to read them. Its Crash buttons kill the process on
the node itself (`kill -9`), through Docker.

## Temporal around what is already there

**n8n** runs as it comes from its makers, in a pod of its own, and nothing is loaded into it. It hands the process to
Temporal with two of its own nodes, in the workflow "Trial request" (`python/n8n/trial-request.json`):

1. A **Webhook** node takes the web shop's request.
2. An **HTTP Request** node starts `TrialRequestWorkflow` through Temporal's HTTP API
   (`POST http://temporal:7243/api/v1/namespaces/default/workflows/<reference>`), with the request as its input and
   `WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING`, so a request that arrives twice starts one process. The task queue is the
   one the request's header `X-Temporal-Task-Queue` names, `n8n` without one, so the page decides the language.

From there the process is Temporal's: `python/n8n/workflow.py` (and `java/n8n/`) makes the calls that n8n's nodes made,
in the same order and with the same idempotency keys: open the customer record, reserve the device, wait 3 seconds,
tell the account manager when the device is worth more than $1,000, and tell the customer. Its worker is a deployment
of its own, `n8n-worker` (and `n8n-worker-java`), so the process outlives n8n and any one worker.

The second workflow, "Trial request, without Temporal" (`trial-request-alone.json`), makes the same calls with n8n's own
nodes. The demonstration kills n8n in the middle of each: the first loses nothing, the second loses the run.

The editor is at http://localhost:5678 (`demo@example.com`, password `temporal-demo`; only this computer can open
it).

### Hand a workflow of your own to Temporal

1. Write the process as a Temporal workflow, and run its worker.
2. In n8n, build a workflow that begins with a **Webhook** node and starts it with an **HTTP Request** node, as "Trial
   request" does. Press **Publish**.
3. Send it a request, and watch the process at `http://localhost:8400/python/watch?id=<the reference>`.

With the sample workflow:

```bash
ID=trial-my-run-1
curl -X POST http://localhost:5678/webhook/trial-request \
  -H 'Content-Type: application/json' -H 'X-Temporal-Task-Queue: n8n' \
  -d "{\"reference\": \"$ID\", \"name\": \"Pat Lee\", \"item\": \"laptop\", \"value\": 1200}"
```

### A Python script

An ordinary release script, `python/script/release.py` (and `java/script/Release.java`), builds, checks, rolls out
region by region and tells the team. It is not changed. Each of its four functions becomes an activity, one line around
the function (`python/script/activities.py`), and `ReleaseScriptWorkflow` (`python/script/workflow.py`) calls them in
the script's order, with the script's one rule: fewer than 200 passed checks, and nothing is released.

```bash
source .venv/bin/activate          # the project's Python and libraries
python -m script.release 2.4       # the script alone
python -m script.worker            # a worker for it
python -m script.start 2.4         # the same release, through Temporal
```

A worker that dies in the middle of the loop takes nothing with it: another one goes on at the region where it stopped,
and no region is rolled out twice. A function runs on a thread of its own while its activity heartbeats, so a worker
that dies is noticed in seconds.
