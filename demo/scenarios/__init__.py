"""The demonstrations: each one answers a question a customer asks, by running it for real and narrating it.

Every scenario drives the real system: it starts real workflows on the cluster, kills or starts real worker
processes, and reads the outcome back from the service. On the first page the outside systems (bank, warehouse,
carrier, supplier, mail) are files that the activities read and write; the business page's are real microservices in
Kubernetes (``services/``); the agent's model is whichever ``.env`` offers.

Decisions by a person are not taken here: a waiting workflow shows its own buttons on the watch screen (see
``demo.timeline`` and ``blocks.human``), so the same buttons work for any workflow, started from anywhere.

A run is carried out by the workers of the language its visitor chose (``demo.languages``), part by part: a part that
is not written in that language runs in Python, and the run says so.

Modules: ``base`` is what every demonstration is made of. ``orders``, ``processes``, ``agent`` and ``platform`` hold
the first page's scripts; ``business``, ``failures``, ``attached`` and ``pods`` hold the business page's;
``distributed``, ``tickets`` and ``training`` hold those of the pages with their names. This one is the catalogue.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import itertools
from typing import Any

from temporalio.client import Client

from purchase.shared import AUTO_APPROVE_LIMIT

from .. import languages
from ..workers import WorkerPool
from . import agent, attached, business, distributed, failures, orders, platform, pods, processes, tickets, training
from .base import Button, Run, Scenario, Stage

__all__ = ["Button", "Run", "Scenario", "Scenarios", "Stage"]

LIMIT = f"${AUTO_APPROVE_LIMIT:,.0f}"

DURABLE, AGENTS, OPERATIONS = "Durable processes", "AI agents", "Running it for real"
"""The headings the page groups the questions under."""

PROCESSES, FAILURES, EXISTING, KUBERNETES = (
    "Business processes",
    "When the systems fail",
    "Around what is already there",
    "In Kubernetes",
)
"""The headings of the business page."""

BELOW, LOAD = "When the ground moves", "When many want something at once"
"""The headings of the distributed systems page."""

TICKETS, PRODUCTS = "A ticket system, attached", "Any other product"
"""The headings of the integrations page."""

DATA, MACHINE = "When the data is wrong", "When the machine fails"
"""The headings of the training page."""

CATALOG = [
    Scenario("happy", "What does a process look like on Temporal?",
             "Ordinary code. Each step's result is recorded as an event; that history is the process's state.",
             [Button("Place a $50 order")], orders.happy, DURABLE),
    Scenario("crash", "What happens if a server dies in the middle of a payment?",
             "Another worker resumes from the last recorded step. The payment step runs again; the card is "
             "charged once.",
             [Button("Crash the worker mid-payment")], orders.crash, DURABLE),
    Scenario("outage", "What if a system we call is down?",
             "The step is retried on a schedule written in code and run by Temporal, until the system is back.",
             [Button("Take the carrier down")], orders.outage, DURABLE),
    Scenario("approval", "Can a process wait for a person, and undo work if the answer is no?",
             "Yes. The wait costs nothing and survives restarts; a no runs the undo steps in reverse.",
             [Button("Order $5,000 (60 s to decide)", {"timeout": 60})], orders.approval, DURABLE),
    Scenario("purchase", "How are branches, loops and pauses written?",
             f"As plain if, for and while. Under {LIMIT} the branch approves by policy; at or over it the "
             "process pauses for a manager. The supplier check loops until confirmed.",
             [Button(f"3 items, under {LIMIT}", {"unit_price": 150}),
              Button(f"3 items, over {LIMIT}", {"unit_price": 600})], processes.purchase, DURABLE),
    Scenario("scale", "How does it scale?",
             "Add workers. Same code, same queue; throughput follows the number of workers.",
             [Button("120 orders, 1 worker", {"workers": 1, "count": 120}),
              Button("120 orders, 4 workers", {"workers": 4, "count": 120})], orders.scale, DURABLE),
    Scenario("pipeline", "Do we have to rewrite our existing APIs?",
             "No. Each existing call is wrapped in one line; the chain is written as you would anyway.",
             [Button("Run five existing calls")], processes.pipeline, DURABLE),
    Scenario("brain", "What if part of Temporal itself goes down?",
             "Work pauses, nothing is lost. Every service but the database is stateless.",
             [Button("Stop the History service")], orders.brain, DURABLE),
    Scenario("agent", "What happens if a server dies while an AI agent is working?",
             "Another worker picks up the same turn. Model calls already made are not made, or paid for, again.",
             [Button("Crash it, seen from inside and outside"), Button("Open the agent chat", href="/chat")],
             agent.agent_crash, AGENTS),
    Scenario("model", "What if the AI model is down or rate-limited?",
             "The agentic turn is retried until the model answers. The conversation waits; nothing is lost.",
             [Button("Take the model down")], agent.agent_outage, AGENTS),
    Scenario("deploy", "Can we change the code while processes are running?",
             "Yes. Each process finishes on the version it started on; new ones get the new version.",
             [Button("Release version 2 mid-flight")], platform.deploy, OPERATIONS),
    Scenario("check", "How do we know a change is safe before it ships?",
             "Replay real histories against the new code in the build. An unsafe edit fails there, not in "
             "production.",
             [Button("Test an edit on a running process")], platform.check_edit, OPERATIONS),
    Scenario("encryption", "Can Temporal read our data?",
             "No. Data is encrypted before it leaves your workers, with a key only you hold.",
             [Button("Run an encrypted payroll")], platform.encryption, OPERATIONS),
    Scenario("schedule", "Does it replace cron?",
             "Yes. A schedule can be paused, run by hand and asked to make up missed runs, and every run has a "
             "history.",
             [Button("Report every 10 seconds")], platform.schedule, OPERATIONS),
    Scenario("batch", "What about thousands of items at once?",
             "One child process per item, each with its own history and retries. Losing a worker costs seconds.",
             [Button("500 statements, lose a worker", {"count": 500})], platform.fan_out, OPERATIONS),
    Scenario("sale", "Can one order run across five systems?",
             "Yes. One workflow reserves, charges, ships, waits for the delivery and posts the invoice. Each system "
             "keeps its own database.",
             [Button("Order 2 laptops")], business.sale, PROCESSES, "business"),
    Scenario("onboarding", "How do we open a customer when half the work is waiting?",
             "Checks run side by side. A provider answers later, a person reviews, reminders go out, and the process "
             "waits without holding anything.",
             [Button("A clear case"), Button("An unclear identity", {"name": "Sam Rivera"}),
              Button("Documents are missing", {"documents": False})], business.onboarding, PROCESSES, "business"),
    Scenario("subscription", "Can a process run for years?",
             "One workflow is one customer. It bills every month, and can be changed while it runs.",
             [Button("Start a subscription")], business.subscription, PROCESSES, "business"),
    Scenario("lost-reply", "What if the payment went through, but the answer was lost?",
             "The step is sent again with the same key. The card is charged once.",
             [Button("Lose two answers")], failures.lost_reply, FAILURES, "business"),
    Scenario("refused", "What if the last system says no?",
             "What the others did is taken back, newest first: the saga pattern.",
             [Button("Ship to Antarctica")], failures.refused, FAILURES, "business"),
    Scenario("service-down", "What if a service is down?",
             "The request is repeated until the service is back. The order waits; it does not fail.",
             [Button("Kill the warehouse service", {"how": "crash"}),
              Button("Switch the carrier off", {"how": "off"})], failures.service_down, FAILURES, "business"),
    Scenario("workers-down", "What if every worker dies, or we release in the middle?",
             "Nothing is lost. New pods read the history and go on.",
             [Button("Kill every worker", {"how": "crash"}),
              Button("Release during 6 orders", {"how": "release"})], failures.workers_down, FAILURES, "business"),
    Scenario("finance-offline", "What about a system behind a firewall, that is offline?",
             "A special worker runs beside it and connects out. While it is away, its work waits in its queue.",
             [Button("Switch the finance worker off")], failures.finance_offline, FAILURES, "business"),
    Scenario("messages", "What if a message arrives twice, or never?",
             "Twice counts once. After a while without one, the process asks.",
             [Button("Twice", {"how": "twice"}), Button("Never", {"how": "never"})],
             failures.messages, FAILURES, "business"),
    Scenario("script", "Can a script we already have survive a crash?",
             "Yes, as it is. Each of its functions becomes an activity, one line around it, and a short workflow "
             "calls them in the script's order.",
             [Button("Run the release script"), Button("Kill it in the middle", {"how": "crash"})],
             attached.script_run, EXISTING, "business"),
    Scenario("n8n", "Can Temporal protect a workflow tool we already have?",
             "Yes. n8n takes the request on its webhook and starts the process in Temporal with its own HTTP Request "
             "node. Nothing is added to n8n, and the process outlives it.",
             [Button("Run the n8n workflow"), Button("Kill n8n and the worker in the middle", {"how": "crash"}),
              Button("The same kill, without Temporal", {"how": "alone"}),
              Button("Switch e-mail off", {"how": "down"})], attached.n8n_run, EXISTING, "business"),
    Scenario("replicas", "What changes when the YAML says 4 workers instead of 1?",
             "Only the speed, and only where the work waits for these workers.",
             [Button("40 orders, 1 pod", {"pods": 1}), Button("40 orders, 4 pods", {"pods": 4})],
             pods.replicas, KUBERNETES, "business"),
    Scenario("everything", "Does all of it still work?",
             "Every test above, one after another. After each, every system is asked what it holds.",
             [Button("Run every test")], pods.everything, KUBERNETES, "business"),
    Scenario("split", "What if the network splits between the workers and Temporal?",
             "The steps that cannot report are given out again. The same key goes along, so nothing is done twice.",
             [Button("Cut the network during 6 orders")], distributed.split, BELOW, "distributed"),
    Scenario("power", "What if Temporal itself loses power, with its database?",
             "It says yes only to what is on the disk. When the power is back, every process goes on.",
             [Button("Kill the database and two services")], distributed.power, BELOW, "distributed"),
    Scenario("rush", "Who adds workers when the orders pile up?",
             "Whoever watches the queue. The Temporal Service knows how much waits in it.",
             [Button("120 orders, with a scaler"), Button("The same, one pod", {"scaler": False})],
             distributed.rush, LOAD, "distributed"),
    Scenario("fair", "What if one customer sends 300 jobs and another sends 10?",
             "The queue takes the customers in turns. The small one does not wait for the big one.",
             [Button("In turns"), Button("First come, first served", {"fair": False})],
             distributed.fair, LOAD, "distributed"),
    Scenario("partner", "What if a partner takes only 5 requests a second?",
             "The queue gives out no more than that, for all workers together.",
             [Button("60 prices, a limit on the queue"), Button("Only retries", {"limit": False})],
             distributed.slow_partner, LOAD, "distributed"),
    Scenario("ticket", "Can a ticket work on itself?",
             "Yes. The webhook starts a workflow. It collects the facts, a model advises, a person answers in the "
             "ticket, and the workflow repairs the shop and closes it.",
             [Button("A customer reports an error")], tickets.incident, TICKETS, "integrations"),
    Scenario("ticket-away", "What if the ticket system is down, or its answer is lost?",
             "The workflow goes on, and writes when it can. A mark in each comment shows whether it was written.",
             [Button("Switch the ticket system off", {"how": "off"}), Button("Lose an answer", {"how": "lost"})],
             tickets.incident, TICKETS, "integrations"),
    Scenario("ticket-hooks", "What if a webhook comes twice, or never?",
             "One ticket has one workflow, because its number is the Workflow ID. A schedule finds what nobody sent.",
             [Button("Four times", {"how": "twice"}), Button("Never", {"how": "never"})],
             tickets.webhooks, TICKETS, "integrations"),
    Scenario("ticket-silence", "What if nobody answers?",
             "It looks for itself, reminds people, and hands the ticket over when its time is up.",
             [Button("An urgent ticket, no answer")], tickets.silence, TICKETS, "integrations"),
    Scenario("describe", "Does somebody have to write a connector for each product?",
             "No. The product describes its own API, and every operation in it becomes a step with the right retries.",
             [Button("Read Jira", {"product": "jira"}), Button("GitHub", {"product": "github"}),
              Button("PagerDuty", {"product": "pagerduty"}), Button("Argo Workflows", {"product": "argo"})],
             tickets.describe, PRODUCTS, "integrations"),
    Scenario("train-found", "Can a training run find bad data by itself?",
             "What is far off, yes. A step looks at its rows before it learns from them, and leaves a bad section "
             "out.",
             [Button("A section that is far off"), Button("One that is a little wrong", {"fault": "mild"})],
             training.found, DATA, "training"),
    Scenario("train-corrected", "What if the data is corrected in the middle of a run?",
             "The table gets a new version. The run goes back to the last checkpoint before the first changed row, "
             "and no further.",
             [Button("Correct 12 rows while it trains")], training.corrected, DATA, "training"),
    Scenario("train-named", "What if rows must come out that no loss can see?",
             "A person names them. The run drops every checkpoint that was built on them, and trains on without "
             "them.",
             [Button("Take 24 rows out while it trains")], training.named, DATA, "training"),
    Scenario("train-crash", "What if the machine that trains dies?",
             "The next worker trains the steps since the last checkpoint again. The adapter is the same.",
             [Button("Kill the trainer in the middle")], training.crashed, MACHINE, "training"),
]  # fmt: skip
"""The demonstrations, in the order the pages list them."""


class Scenarios:
    """Runs demonstrations in the background and keeps recent runs for the screen."""

    def __init__(self, client: Client, pool: WorkerPool) -> None:
        """Prepare the catalogue.

        Args:
            client: The connection to Temporal.
            pool: The worker processes on this computer.
        """
        self.stage = Stage(client, pool)
        self.catalog = {scenario.key: scenario for scenario in CATALOG}
        self.runs: dict[str, Run] = {}
        self._ids = itertools.count(1)
        self._tasks: set[asyncio.Task[None]] = set()

    def launch(self, key: str, params: dict[str, Any]) -> Run:
        """Start a scenario in the background and return its run at once.

        Args:
            key: The demonstration's key.
            params: The options of the button that was pressed.

        Returns:
            The new run.
        """
        scenario = self.catalog[key]
        run = Run(id=f"r{next(self._ids)}", scenario=key, question=scenario.question, answer=scenario.answer)
        run.language = languages.chosen().key  # the request's choice; from here on the run keeps its own
        self.runs[run.id] = run
        task = asyncio.create_task(self._guard(run, scenario, params))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return run

    async def _guard(self, run: Run, scenario: Scenario, params: dict[str, Any]) -> None:
        """Run a scenario's script; any error ends the run as failed, with the error narrated.

        The run's language is fixed here, in the run's own task, before the script starts: what another request
        chooses meanwhile does not reach it.
        """
        languages.choose(run.language, lambda text: run.say(text, "warn"), run.parts)
        try:
            await languages.look()
            await scenario.body(self.stage, run, params)
            run.state = "done"
        except Exception as error:  # noqa: BLE001 - shown to the presenter instead of lost in a log
            run.say(f"{type(error).__name__}: {error}", "error")
            run.state = "failed"
        finally:
            run.actions = []

    async def close(self) -> None:
        """Cancel runs in progress and let them clean up, for example a schedule or a service they stopped."""
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
