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
| 11 | Can Temporal protect a workflow tool we already have? | The real n8n, unchanged: killed in the middle with Temporal attached, and without |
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
less than 100 MB, so the three Java pods take about 0.7 GB of the cluster's 3 GB.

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

It is one container with at most 3 GB of memory. `kubectl` runs inside it, so these commands cannot reach any other
cluster. The business page uses an account limited to the `business` namespace (`k3s/cluster.yaml`). It has no access
to Secret objects. It may scale only the deployments the page scales, and change the pod template of one deployment,
`general-worker`, which is how the page releases it. In Kubernetes, whoever may change a pod template can start a pod
that reads the namespace's secrets, so treat this account as able to read them. Its Crash buttons kill the process on
the node itself (`kill -9`), through Docker.

## Temporal around what is already there

**n8n** runs as it comes from its makers, in a pod of its own. One setting in `k3s/n8n.yaml` loads
`python/n8n/attach.cjs` into its process. As n8n loads its code, the wrapper looks for the class that runs nodes, reads
the names of that method's parameters from its source, and puts itself in front of it. Then each run started by a
webhook gets a workflow in Temporal, and each node is an activity:

1. n8n's loop comes to a node. The wrapper holds it until the activity for that step starts.
2. The node runs, and its output completes the activity. When a system does not answer, the activity fails, Temporal
   waits, and the node runs again.
3. If n8n dies, the same request is sent to it again with the recorded outputs. Finished nodes return theirs without
   running, and the run goes on where it stopped.

The worker for this runs in the same pod (a sidecar), so the wrapper is not reachable from outside it. If an n8n update
renames what the wrapper needs, it says so in n8n's log and n8n runs as usual. Runs started by a schedule or by hand
are not covered, because only a request can be sent again. Outputs are stored in Temporal, so they must be smaller
than 2 MB, and what they contain can be read there.

The editor is at http://localhost:5678 (`demo@example.com`, password `temporal-demo`; only this computer can open
it). The sample workflow is "Trial request".

### Drop in a workflow of your own

1. Open http://localhost:5678 and build a workflow, or import one from a file. It must begin with a **Webhook** node,
   because only a request can be sent again.
2. Press **Publish**.
3. Send it a request. The header names the workflow in Temporal; without it the name is `n8n-` and n8n's own number.
4. Watch it at `http://localhost:8400/watch?id=<the name>`. Every node is an activity, loops included.

With the sample workflow:

```bash
ID=my-run-1
curl -X POST http://localhost:5678/webhook/trial-request \
  -H 'Content-Type: application/json' -H "X-Temporal-Workflow: $ID" \
  -d "{\"reference\": \"$ID\", \"name\": \"Pat Lee\", \"item\": \"laptop\", \"value\": 1200}"
```

Nothing in the workflow refers to Temporal, and the wrapper knows nothing about the workflow. To attach another n8n,
give it the same two things as `k3s/n8n.yaml` does: `NODE_OPTIONS=--require /path/to/attach.cjs`, and the worker
(`python -m n8n.worker`) beside it. Both need to find Temporal: `TEMPORAL_HTTP` for the wrapper, `TEMPORAL_ADDRESS` for
the worker.

### A Python script

A script works the same way with `python/script/attach.py`:

```bash
source .venv/bin/activate                                      # the project's Python and libraries
python -m script.release 2.4                                   # the script alone
python -m script.attach script.release:release                 # a worker for it
python -m script.attach script.release:release --start 2.4     # the same script, through Temporal
```

The wrapper finds the functions that the module defines and makes each call to one a step, labelled with the
function's description and arguments. To run step 4, the script starts from its first line, steps 1 to 3 return what
was recorded, step 4 is carried out, and the script is stopped where step 5 begins. What a script does between its
steps must therefore give the same result each time.
