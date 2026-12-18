# Distributed systems

[Back to the front page](../README.md)

![120 orders at once: the queue and the worker pods, second by second](distributed.webp)

http://localhost:8400/distributed breaks what lies below the programs: the network, the database, and the idea that
there is always enough room. The workers and the services run in Kubernetes, Temporal runs beside it as separate
services, and each system keeps its own database. After each fault the page asks every system what it holds, and the
run fails if an order is missing or there twice.

| Question | What is done | What was measured |
|---|---|---|
| **What if the network splits?** | Packets between the workers and Temporal are dropped (`iptables`, no error for anybody) while six orders run. The workers still reach the bank and the warehouse, so they do work that they cannot report | 6 steps were given out again. Every system held each of the six orders once |
| **What if the database loses power?** | `kill -9` for PostgreSQL, History and Matching while three orders run, and a customer orders meanwhile | All four orders finished once. The shop needed 12 tries until Temporal took the new one |
| **What if 120 orders come at once?** | One worker pod, then the same with a scaler that reads how much waits in the queue | 64 to 75 s with one pod. 13 to 16 s with the scaler, which went up to 6 pods |
| **Can one customer block all the others?** | A big customer sends 300 jobs, a small one sends 10 a second later | The small customer waited 12.7 s in an ordinary queue, and 1.2 s in one that takes turns |
| **How do we protect a partner that is slow?** | 60 prices from a service that answers 5 requests a second and refuses the rest with 429 | 390 requests with retries alone, 330 of them refused. 64 requests with a limit on the queue, 4 refused |

The numbers are from the workstation named in [What has been checked](VALIDATION.md). Yours will differ; the records
in the systems may not.

## What each one teaches

**At least once, plus a key.** Nobody can promise that a step runs exactly once: a worker that cannot report looks
just like one that is dead. Temporal gives the step out again after its heartbeat timeout, and the step then runs on
both sides of the split. The result is still right, because both attempts send the same `Idempotency-Key` and each
service answers a key it knows with the first answer. The guarantee is made by the two together. A system without keys
needs another way, such as the one in [Integrations](INTEGRATIONS.md#doing-it-once).

**A yes is a promise.** Temporal answers "started" after the database has written it down. What it said yes to
survives a power cut. What it did not say yes to is the caller's to try again, and the order number as workflow ID
makes trying again safe: `id_conflict_policy=USE_EXISTING` returns the order that is already there.

**The queue is the number to scale by.** A worker that waits for a slow service uses no processor time, so a scaler
that watches the processor sees nothing. `python/blocks/scaler.py` is the rule on its own: one pod for every 15 waiting
steps, up at once, down only after 8 quiet seconds. [KEDA](https://keda.sh/docs/latest/scalers/temporal/) applies such
a rule to the same number in production. Pods are taken away gracefully: they stop asking for work and finish what
they have.

**Fairness is a word on the job.** `Priority(fairness_key=customer)` at the start, and the queue gives out work to the
customers in turns. There is no queue for each customer and no extra worker. The server must allow it for the queue:
`cluster/dynamicconfig/development-sql.yaml` does that for `busy-jobs`, with one partition, because turns are taken
within a partition and a small load is spread thin over several.

**A limit belongs to the queue.** A limit in the worker's code has to be divided by the number of workers, and is
wrong when that changes. `python/busy/limits.py` sets it on the queue itself (`UpdateTaskQueueConfig`), for all workers
together, while they run. The same can be done by hand:

```bash
bin/temporal task-queue config set --task-queue busy-quotes --task-queue-type activity \
  --queue-rps-limit 4 --queue-rps-limit-reason "the partner takes 5 requests a second"
```

A refusal that comes anyway carries `Retry-After`, and the step passes it on as the time of its next attempt
(`next_retry_delay`).

## What this does not show

Everything runs on one computer. The containers fail one by one, the way services do, but one power switch still turns
all of it off. A copy of the database in another data centre, and a Temporal Service that moves there when a region
is lost, are not here: that is
[multi-region replication](https://docs.temporal.io/cloud/high-availability) in Temporal Cloud, or your own database's
replication.

## Where the code is

| File | What it does |
|---|---|
| `demo/scenarios/distributed.py` | The five runs |
| `python/blocks/containers.py` | Cuts the network and the power, and puts them back. It touches the demonstration's own containers only |
| `python/blocks/scaler.py` | How many workers a backlog needs |
| `python/busy/workflow.py`, `python/busy/worker.py` | The jobs of the two customers, and the prices from the partner |
| `services/partner.py` | The partner that answers five requests a second |
