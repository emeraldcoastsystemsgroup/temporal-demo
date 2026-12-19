# Integrations: ticket systems and other products

[Back to the front page](../README.md)

![A ticket worked on by a workflow, and the products that can be attached](integrations.webp)

http://localhost:8400/integrations attaches Temporal to a ticket system that has never heard of it. The ticket system
is a real one: [Gitea](https://about.gitea.com), in Kubernetes, at http://localhost:3300. Sign in as `demo` (who may
change the project) or `sam` (a customer), password `temporal-demo`.

A customer's ticket becomes one workflow. It thanks the customer, reads the shop's log and its releases, asks a model
what it thinks, checks the advice with plain code, and puts the question into the ticket. Somebody answers with a
comment. The same workflow then repairs the shop, tests it, reports, and closes the ticket.

| Question | What the run shows |
|---|---|
| **Can a ticket work on itself?** | A broken release, a customer's ticket, an answer in the ticket, a repaired shop: closed after 19 s |
| **What if the ticket system's answer is lost?** | The comment was written but nobody heard so. The second attempt finds it and does not write another |
| **What if the ticket system is off?** | The workflow goes on with the rest, and writes when it is back |
| **What if nobody answers?** | It looks into the ticket itself, reminds people, sets a label and hands the ticket over. The waits are timers in the workflow |
| **What if a webhook comes four times, or never?** | Four deliveries are one workflow. Without any, a schedule finds the ticket, and the workflow finds the answer |
| **Does somebody have to write a connector for each product?** | It reads the product's own description of its API. GitHub's has 1,307 operations, Jira's 631 |

## One connector for every product

Most products describe their API in a file (OpenAPI, also called Swagger). `python/connect/` reads it, and every
operation in it is a step that a workflow can use by its name:

```python
await use(
    "gitea.issueCreateComment",
    "Answer the ticket",
    {"owner": "demo", "repo": "checkout", "index": 7},
    body={"body": "Thank you."},
    keep=["id"],
)
```

There is no list of operations in the code and nothing is generated. One activity carries out all of them
(`@activity.defn(dynamic=True)` in `python/connect/call.py`), and each appears under its own name in the history and the
Web UI. `keep` names the parts of the answer that go into the history; the rest stays out of it.

**To connect a product**, put its address and its key into `.env` and start the demonstration again:

```bash
JIRA_URL=https://your-company.atlassian.net
JIRA_KEY=...        # for Jira: base64 of "email:api token"
```

Six are listed in `python/connect/products.toml`: Gitea, Jira, Jira Service Management, GitHub, PagerDuty and Argo
Workflows. Another one is five lines there: its name, its address, where its description is, and what its
`Authorization` header looks like. Only Gitea is run here. For the others the description has been read and no request
has been sent, because that needs your account.

## Doing it once

A step may run more than once, so the connector decides by the kind of request:

| Request | Tried again after a lost answer? |
|---|---|
| Reads, `PUT` and `DELETE` | Yes: twice gives the same as once |
| `POST` and `PATCH` with `Once(mark, find, within)` | Yes, after looking for the mark. A comment carries its mark in an invisible HTML comment |
| `POST` and `PATCH` with `repeatable=True` | Yes: the caller says that twice is the same as once, such as closing a ticket |
| Any other `POST` and `PATCH` | No. The step ends with the error `MayBeDone`, and a person or the workflow decides |

A refusal is final when trying again cannot help (400, 403, 404), and tried again when it can (408, 425, 429, 5xx),
at the time the product names in `Retry-After`.

Looking first is weaker than an idempotency key. If the first request is still under way in the product when the
second attempt looks, both will write. Where a product offers a key, use it.

## Webhooks that come twice, late or never

```
 ticket system ──webhook──► receiver ──signal with start──► workflow ticket-checkout-7 ──► comments, labels, closing
       ▲                                                        │         ▲
       └────────────── looks for answers itself ────────────────┘         │
       └────────────── the schedule `tickets-sweep` looks for open tickets ┘
```

* The receiver (`services/webhooks.py`) checks the signature and starts the workflow or sends it the message in one
  request, Signal-With-Start. The workflow's ID is the ticket's number, so a second delivery finds the first one's
  workflow. A ticket whose workflow has ended is not worked on again.
* A comment counts once, by the comment's own id, however it was found.
* A workflow that has heard nothing for a while reads the ticket itself. A schedule lists the open tickets every five
  minutes and starts what is missing. A webhook therefore only makes it faster; nothing depends on it.

Who may decide is asked of the ticket system, with the rights it has now. What counts as a decision is plain code: the
comment has to begin with one of the choices, or with "yes" for the first. The model never reads the answer.

## Where the code is

| File | What it does |
|---|---|
| `python/connect/describe.py` | Reads a product's description of its API |
| `python/connect/call.py` | The one activity that carries out every operation |
| `python/connect/hooks.py` | Opens a signed webhook |
| `python/tickets/workflow.py` | The ticket's workflow, and the sweep |
| `python/tickets/door.py` | From a webhook to a workflow |
| `python/tickets/attach.py` | Prepares the ticket system: people, project, labels, webhook, schedule |
| `k3s/tickets.yaml` | The ticket system in Kubernetes |

For a workflow tool that has no such description, see how n8n hands a process to Temporal with its own nodes in
[Business processes](BUSINESS.md).
