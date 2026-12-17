"""The business processes across real services, with the things that go wrong between systems switched on.

Nothing is replaced: the services answer over HTTP and keep their own databases, and their messages reach the
workflows through the webhooks service, as in the cluster.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Any

import pytest
from temporalio.client import Client, WorkflowHandle, WorkflowUpdateFailedError, WorkflowUpdateStage
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Replayer, Worker

from business import systems
from business.activities import BY_QUEUE
from business.shared import FINANCE, GENERAL, PAYMENTS, Application, Line, SalesOrder, Subscription
from business.start import laptops, start
from business.worker import WORKFLOWS
from tools import record_histories as histories

from .company import KEY, Company


@pytest.fixture(scope="session")
def company_systems(env: WorkflowEnvironment, tmp_path_factory: pytest.TempPathFactory) -> Iterator[Company]:
    """Run every system for the length of this file's tests."""
    company = Company(tmp_path_factory.mktemp("company"))
    company.start(env.client)
    yield company
    company.stop()


@pytest.fixture
def company(company_systems: Company, monkeypatch: pytest.MonkeyPatch) -> Iterator[Company]:
    """Every system, well, and known to the activities."""
    for name, url in company_systems.urls.items():
        monkeypatch.setenv(f"{name.upper()}_URL", url)
    monkeypatch.setenv("PAYMENTS_KEY", KEY)
    yield company_systems
    company_systems.well()


@asynccontextmanager
async def worker(client: Client, queue: str) -> AsyncIterator[None]:
    """Run a worker on one of the business's queues.

    Args:
        client: The connection to the test's Temporal Service.
        queue: The queue it takes work from.
    """
    workflows: list[type] = WORKFLOWS if queue == GENERAL else []
    async with Worker(client, task_queue=queue, workflows=workflows, activities=BY_QUEUE[queue]):
        yield


Begin = Callable[[SalesOrder | Application | Subscription], Awaitable[WorkflowHandle[Any, Any]]]


@pytest.fixture
async def begin(env: WorkflowEnvironment, company: Company) -> AsyncIterator[Begin]:
    """Starts processes with all three workers running, and ends what is left of them after the test."""
    async with AsyncExitStack() as stack:
        for queue in (GENERAL, PAYMENTS, FINANCE):
            await stack.enter_async_context(worker(env.client, queue))
        handles = []

        async def begin(process: SalesOrder | Application | Subscription) -> WorkflowHandle[Any, Any]:
            """Start one process."""
            handles.append(await start(env.client, process))
            return handles[-1]

        yield begin
        for handle in handles:
            if (await handle.describe()).status.name == "RUNNING":  # type: ignore[union-attr]
                await handle.execute_update("cancel")  # only a subscription runs on; a step cut off stops time skipping
                await ended(handle)


async def until(check: Callable[[], Awaitable[Any]], seconds: float = 20) -> Any:
    """Ask again and again until the answer is true.

    Args:
        check: What to ask.
        seconds: How long to go on.

    Returns:
        The first answer that is true.

    Raises:
        AssertionError: It did not happen in time.
    """
    for _ in range(int(seconds / 0.05)):
        if found := await check():
            return found
        await asyncio.sleep(0.05)
    raise AssertionError("it never happened")


async def ended(handle: WorkflowHandle[Any, Any]) -> Any:
    """Wait for a process to end, in real time: the services' messages do not come faster when a test skips time.

    Args:
        handle: The process.

    Returns:
        Its result.
    """

    async def look() -> bool:
        """Check whether the process has closed."""
        return (await handle.describe()).status.name != "RUNNING"  # type: ignore[union-attr]

    await until(look)
    return await handle.result()


def new(kind: str) -> str:
    """Make an id that is not used yet.

    Args:
        kind: What it starts with.

    Returns:
        The id.
    """
    return f"{kind}-{uuid.uuid4().hex[:8]}"


def order(**changes: Any) -> SalesOrder:
    """Make an order that is delivered at once.

    Args:
        **changes: The fields that differ.

    Returns:
        The order.
    """
    return laptops(new("sale"), delivery_seconds=0.2, **changes)


# ------------------------------------------------------------------------------------------------ order to cash


async def test_an_order_reaches_the_books_in_every_system(begin: Begin, company: Company) -> None:
    sale = order()
    result = await ended(await begin(sale))
    assert (result.state, result.total) == ("completed", 2400.0)
    assert company.holds("inventory", sale.order_id) == [("2 x laptop", "reserved")]
    assert company.holds("payments", sale.order_id) == [("$2,400.00", "charged")]
    assert company.holds("shipping", sale.order_id) == [(result.tracking, "delivered")]
    assert company.holds("ledger", sale.order_id) == [(f"invoice {result.invoice}", "$2,400.00")]
    assert len(company.holds("notices", sale.order_id)) == 1


async def test_a_refusal_at_the_end_is_taken_back_everywhere(begin: Begin, company: Company) -> None:
    sale = order(address="Base 4, Antarctica")
    result = await ended(await begin(sale))
    assert (result.state, result.reason) == ("cancelled", "no delivery to Base 4, Antarctica")
    assert company.holds("inventory", sale.order_id) == [("2 x laptop", "put back")]
    assert company.holds("payments", sale.order_id) == [("$2,400.00", "refunded")]
    assert company.holds("shipping", sale.order_id) == company.holds("ledger", sale.order_id) == []


async def test_a_declined_card_puts_the_stock_back(begin: Begin, company: Company) -> None:
    sale = order(card="card-empty")
    assert (await ended(await begin(sale))).reason == "there is not enough money on the card"
    assert company.holds("inventory", sale.order_id) == [("2 x laptop", "put back")]
    assert company.holds("payments", sale.order_id) == []


async def cancel_while(stage: str, handle: WorkflowHandle[Any, Any]) -> None:
    """Cancel an order in the middle of one step, and wait for it to close.

    Args:
        stage: Where the order is when it is cancelled.
        handle: The order.
    """

    async def there() -> bool:
        """Check whether the order has come to the step, and the step has begun."""
        pending = (await handle.describe()).raw_description.pending_activities
        return await handle.query("stage") == stage and any(step.attempt and step.state == 2 for step in pending)

    await until(there)
    await handle.cancel()

    async def closed() -> bool:
        """Check whether the order has closed."""
        return (await handle.describe()).status.name != "RUNNING"  # type: ignore[union-attr]

    await until(closed)


async def test_a_cancel_while_the_card_is_charged_ends_refunded(begin: Begin, company: Company) -> None:
    sale = order()
    company.slow("payments", 1.5)
    handle = await begin(sale)
    await cancel_while("charging the card", handle)
    assert (await handle.describe()).status.name == "CANCELED"  # type: ignore[union-attr]
    assert company.holds("inventory", sale.order_id) == [("2 x laptop", "put back")]
    assert company.holds("payments", sale.order_id) == [("$2,400.00", "refunded")]
    assert company.holds("shipping", sale.order_id) == []


async def test_a_cancel_that_comes_while_the_carrier_books_is_too_late(begin: Begin, company: Company) -> None:
    sale = order()
    company.slow("shipping", 1.5)
    handle = await begin(sale)
    await cancel_while("booking the parcel", handle)
    assert (await handle.result()).state == "completed"
    assert company.holds("payments", sale.order_id) == [("$2,400.00", "charged")]


async def test_an_order_is_reserved_whole_or_not_at_all(begin: Begin, company: Company) -> None:
    sale = order()
    sale.lines.append(Line("headset", 1, 80.0))
    assert (await ended(await begin(sale))).reason == "not enough headset in stock"
    assert company.holds("inventory", sale.order_id) == []


@pytest.mark.parametrize("system", ["inventory", "payments", "shipping", "notices", "ledger"])
async def test_a_lost_reply_never_does_the_work_twice(system: str, begin: Begin, company: Company) -> None:
    sale = order()
    company.fault(system, "lose_replies", times=2)
    handle = await begin(sale)
    assert (await ended(handle)).state == "completed"
    for name in ("inventory", "payments", "shipping", "notices", "ledger"):
        assert len(company.holds(name, sale.order_id)) == 1, name


async def test_a_system_that_is_down_is_waited_for(begin: Begin, company: Company) -> None:
    sale = order()
    company.fault("shipping", "down", times=2)
    assert (await ended(await begin(sale))).state == "completed"


async def test_a_message_that_comes_twice_counts_once(begin: Begin, company: Company) -> None:
    sale = order()
    company.fault("shipping", "repeat_messages")
    assert (await ended(await begin(sale))).state == "completed"
    assert len(company.holds("ledger", sale.order_id)) == 1


async def test_a_message_that_never_comes_is_asked_for(begin: Begin, company: Company) -> None:
    sale = order(message_seconds=1)
    company.fault("shipping", "lose_messages")
    handle = await begin(sale)
    assert (await ended(handle)).state == "completed"
    history = (await handle.fetch_history()).to_json()
    assert "find_parcel" in history and "WORKFLOW_EXECUTION_SIGNALED" not in history


async def test_work_for_a_worker_that_is_away_waits(env: WorkflowEnvironment, company: Company) -> None:
    """The finance worker is offline: the order ships, and its invoice is posted when the worker is back."""
    sale = order()
    async with worker(env.client, GENERAL), worker(env.client, PAYMENTS):
        handle = await start(env.client, sale)

        async def posting() -> bool:
            """Check whether the order waits for the finance worker."""
            return bool(await handle.query("stage") == "posting the invoice")

        await until(posting)
        await asyncio.sleep(0.5)
        assert company.holds("ledger", sale.order_id) == []
        async with worker(env.client, FINANCE):
            assert (await ended(handle)).state == "completed"


# ------------------------------------------------------------------------------------------------ onboarding


async def test_a_clear_applicant_becomes_a_customer(begin: Begin, company: Company) -> None:
    who = Application(new("customer"), "Pat Lee")
    assert (await ended(await begin(who))).state == "customer"
    assert company.holds("customers", who.customer_id) == [("Pat Lee", "active")]
    assert company.holds("identity", who.customer_id) == [("Pat Lee", "97% match")]
    assert len(company.holds("ledger", who.customer_id)) == 1


@pytest.mark.parametrize(("choice", "state"), [("accept", "customer"), ("decline", "declined")])
async def test_a_person_decides_about_an_unclear_one(choice: str, state: str, begin: Begin, company: Company) -> None:
    who = Application(new("customer"), "Sam Rivera")
    handle = await begin(who)
    question = await until(lambda: handle.query("awaiting"))
    assert "61% match" in question["question"]
    await handle.execute_update("decide", choice)
    assert (await ended(handle)).state == state
    assert company.holds("customers", who.customer_id)[0][1] == ("active" if state == "customer" else "closed")


async def test_nobody_on_the_sanctions_list_gets_in(begin: Begin, company: Company) -> None:
    result = await ended(await begin(Application(new("customer"), "Victor Drago")))
    assert (result.state, result.reason) == ("declined", "the name is on the sanctions list")


async def test_missing_documents_are_asked_for_until_they_come(begin: Begin, company: Company) -> None:
    who = Application(new("customer"), "Pat Lee", documents=False, reminder_seconds=3)
    handle = await begin(who)

    async def reminded() -> bool:
        """Check whether the first reminder was sent."""
        return any("Reminder 1" in what for what, _ in company.holds("notices", who.customer_id))

    await until(reminded)
    company.post("identity", "/documents", {"reference": who.customer_id}, key=who.customer_id).raise_for_status()
    assert (await ended(handle)).state == "customer"


async def test_documents_that_never_come_end_it(begin: Begin, company: Company) -> None:
    who = Application(new("customer"), "Pat Lee", documents=False, reminder_seconds=86400)
    result = await (await begin(who)).result()  # the test server skips the days
    assert (result.state, result.reason) == ("declined", "the documents never came")
    assert sum("Reminder" in what for what, _ in company.holds("notices", who.customer_id)) == 3


# ------------------------------------------------------------------------------------------------ subscription


def plan(**changes: Any) -> Subscription:
    """Make a subscription with very short months.

    Args:
        **changes: The fields that differ.

    Returns:
        The subscription.
    """
    return Subscription(new("subscription"), "Pat Lee", **{"month_seconds": 1, "grace_seconds": 20, **changes})


async def test_every_month_is_billed_once(begin: Begin, company: Company) -> None:
    sub = plan(month_seconds=0.3)
    company.fault("payments", "lose_replies", times=1)
    handle = await begin(sub)

    async def three_months() -> bool:
        """Check whether three invoices are posted."""
        return len(company.holds("ledger", sub.subscription_id)) >= 3

    await until(three_months)
    await handle.execute_update("cancel")
    result = await ended(handle)
    assert result.state == "cancelled"
    charges = company.holds("payments", sub.subscription_id)
    assert charges == [("$20.00", "charged")] * result.months
    assert result.collected == 20.0 * result.months
    assert company.holds("customers", sub.subscription_id) == [("Pat Lee", "cancelled")]


async def test_a_new_plan_costs_its_price_from_the_next_month(begin: Begin, company: Company) -> None:
    sub = plan()
    handle = await begin(sub)

    async def months(count: int) -> bool:
        """Check whether this many invoices are posted."""
        return len(company.holds("ledger", sub.subscription_id)) >= count

    await until(lambda: months(1))
    assert await handle.execute_update("change_plan", "pro") == "pro, $50.00 from next month"
    await until(lambda: months(2))
    assert [amount for amount, _ in company.holds("payments", sub.subscription_id)][:2] == ["$20.00", "$50.00"]
    with pytest.raises(WorkflowUpdateFailedError) as refused:
        await handle.execute_update("change_plan", "gold")
    assert "there is no plan 'gold'" in str(refused.value.cause)


async def test_a_plan_change_under_way_finishes_before_the_end_and_none_comes_after(
    begin: Begin, company: Company
) -> None:
    sub = plan()
    handle = await begin(sub)

    async def paid() -> bool:
        """Check whether the first month is paid."""
        return bool(company.holds("ledger", sub.subscription_id))

    await until(paid)
    changing = await handle.start_update("change_plan", "pro", wait_for_stage=WorkflowUpdateStage.ACCEPTED)
    await handle.execute_update("cancel")
    with pytest.raises(WorkflowUpdateFailedError) as refused:
        await handle.execute_update("change_plan", "basic")
    assert "the subscription is ending" in str(refused.value.cause)
    assert await changing.result() == "pro, $50.00 from next month"
    assert (await ended(handle)).state == "cancelled"
    assert company.holds("customers", sub.subscription_id) == [("Pat Lee", "cancelled")]


async def test_a_new_card_saves_a_declined_month(begin: Begin, company: Company) -> None:
    sub = plan(card="card-expired")
    handle = await begin(sub)

    async def asked() -> bool:
        """Check whether the customer was asked for a new card."""
        return bool(company.holds("notices", sub.subscription_id))

    await until(asked)
    assert "declined" in await handle.query("stage")
    await handle.execute_update("change_card", "card-good")

    async def paid() -> bool:
        """Check whether the month is paid."""
        return bool(company.holds("ledger", sub.subscription_id))

    await until(paid)
    assert company.holds("payments", sub.subscription_id)[0] == ("$20.00", "charged")


async def test_a_card_that_stays_declined_ends_it(begin: Begin, company: Company) -> None:
    sub = plan(card="card-expired", grace_seconds=86400)
    result = await (await begin(sub)).result()  # the test server skips the days
    assert (result.state, result.months, result.collected) == ("suspended", 1, 0)
    assert company.holds("payments", sub.subscription_id) == []


# ------------------------------------------------------------------------------------------------ the rest


async def test_record_the_business_histories(begin: Begin, company: Company) -> None:
    """Run each process to its end, replay it, and keep it when histories are recorded."""
    replayer = Replayer(workflows=WORKFLOWS)
    sub = plan(month_seconds=0.3)
    processes = {"order-to-cash": order(), "onboarding": Application(new("customer"), "Pat Lee"), "subscription": sub}
    for name, process in processes.items():
        handle = await begin(process)
        if process is sub:

            async def two_months() -> bool:
                """Check whether two invoices are posted."""
                return len(company.holds("ledger", sub.subscription_id)) >= 2

            await until(two_months)
            await handle.execute_update("change_plan", "pro")
            await handle.execute_update("cancel")
        await ended(handle)
        history = await handle.fetch_history()
        await replayer.replay_workflow(history)
        if histories.recording():
            histories.save(f"business-{name}", history)


async def test_a_refused_order_replays(begin: Begin, company: Company) -> None:
    handle = await begin(order(address="Antarctica"))
    await ended(handle)
    await Replayer(workflows=WORKFLOWS).replay_workflow(await handle.fetch_history())


def test_only_the_key_holder_can_charge(company: Company) -> None:
    body = {"process": "p", "reference": "r", "amount": 1, "card": "card-good"}
    url = f"{company.urls['payments']}/charges"
    answer = systems.httpx.post(url, json=body, headers={"Idempotency-Key": "k"})
    assert (answer.status_code, answer.json()["error"]) == (401, "NotAllowed")
    assert company.holds("payments", "p") == []


def test_a_repeated_request_gets_the_first_answer(company: Company) -> None:
    body = {"process": "q", "reference": "q", "amount": 5, "card": "card-good"}
    first, second = (company.post("payments", "/charges", body, key="charge q") for _ in range(2))
    assert first.json() == second.json()
    assert "idempotent-replay" not in first.headers and second.headers["idempotent-replay"] == "true"
    assert company.holds("payments", "q") == [("$5.00", "charged")]
