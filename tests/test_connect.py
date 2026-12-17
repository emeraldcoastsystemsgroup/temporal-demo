"""The connector: reading a product's description, and what a retry of each request may do.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from typing import Any

import pytest
from temporalio.common import RawValue
from temporalio.converter import DataConverter
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from connect import call as calling
from connect import hooks
from connect import products as known
from connect.describe import read
from connect.shared import Call, Once

from .ticket_server import TicketServer

HERE = {"owner": "demo", "repo": "checkout", "index": 1}


async def carry_out(name: str, call: Call, attempt: int = 1) -> Any:
    """Run the activity under an operation's name, as a worker does.

    Args:
        name: The operation, such as ``gitea.issueGetIssue``.
        call: What it is asked for.
        attempt: Which attempt this is.

    Returns:
        What the product answered.
    """
    place = ActivityEnvironment()
    place.info = replace(place.info, activity_type=name, attempt=attempt)
    return await place.run(calling.call_product, [RawValue(DataConverter.default.payload_converter.to_payload(call))])


# ------------------------------------------------------------------------------------------------ the description


def test_both_forms_of_a_description_are_read() -> None:
    page = {"parameters": {"page": {"name": "page", "in": "query"}}}
    paths = {"/tickets/{id}": {"parameters": [{"name": "id", "in": "path"}], "get": {"summary": "Read  one"}}}
    paths["/tickets"] = {"get": {"operationId": "list", "parameters": [{"$ref": "#/components/parameters/page"}]}}
    paths["/old"] = {"post": {"operationId": "list", "requestBody": {}}}
    new = read({"openapi": "3.1.0", "servers": [{"url": "https://x.example/rest"}], "paths": paths, "components": page})
    assert new["get /tickets/{id}"].about == "Read one"
    assert new["list"].request({"page": 2}) == ("/rest/tickets", {"page": 2})
    assert (new["list_"].method, new["list_"].has_body, new["list_"].repeatable) == ("POST", True, False)
    old = read({"swagger": "2.0", "basePath": "/api/", "paths": paths | {"/tickets": {"delete": {}}}})
    assert old["delete /tickets"].path == "/api/tickets" and old["delete /tickets"].repeatable


def test_arguments_go_where_they_belong() -> None:
    (one,) = read({"swagger": "2.0", "paths": {"/a/{name}/b": {"get": {"operationId": "look"}}}}).values()
    assert one.request({"name": "x/../y z"}) == ("/a/x%2F..%2Fy%20z/b", {})
    with pytest.raises(ValueError, match="look needs name and does not know color"):
        one.request({"color": "red"})
    with pytest.raises(ValueError, match="not an OpenAPI"):
        read({"paths": []})


async def test_a_description_is_kept_for_when_the_product_is_away(tickets: TicketServer) -> None:
    product = calling.products()["gitea"]
    assert "issueGetIssue" in await product.operations()
    tickets.close()
    again = replace(product, _operations={}, _read_at=0.0)
    assert "issueGetIssue" in await again.operations()


def test_the_listed_products_are_complete() -> None:
    for product in known.products().values():
        assert product.name and product.about and "{key}" in product.sign_in
        assert product.description.startswith(("/", "https://"))
    assert not known.products()["jira"].is_connected


def test_a_key_comes_from_the_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("JIRA_SERVICE_URL", "https://x.example/")
    monkeypatch.setenv("JIRA_SERVICE_KEY", "secret")
    product = known.products()["jira-service"]
    assert product.address == "https://x.example" and product.is_connected


# ------------------------------------------------------------------------------------------------ the calls


async def test_only_what_is_wanted_enters_the_history(tickets: TicketServer) -> None:
    tickets.write(1, "demo", "yes")
    listed = await carry_out("gitea.issueGetComments", Call(HERE, keep=["id", "body"]))
    assert listed == [{"id": 1, "body": "yes"}]
    assert (await carry_out("gitea.issueGetIssue", Call(HERE)))["title"] == "It fails"


@pytest.mark.parametrize(
    ("status", "headers", "final", "wait"),
    [
        (422, {}, True, None),
        (403, {}, True, None),
        (503, {}, False, None),
        (429, {"Retry-After": "7"}, False, timedelta(seconds=7)),
    ],
)
async def test_a_refusal_says_whether_and_when_to_try_again(
    tickets: TicketServer, status: int, headers: dict[str, str], final: bool, wait: timedelta | None
) -> None:
    tickets.refusals.append((status, headers))
    with pytest.raises(ApplicationError, match=f"HTTP {status}") as error:
        await carry_out("gitea.issueGetIssue", Call(HERE))
    assert (error.value.non_retryable, error.value.next_retry_delay) == (final, wait)


def test_a_date_says_when_to_come_back() -> None:
    soon = format_datetime(datetime.now(UTC) + timedelta(seconds=90))
    assert timedelta(seconds=80) < calling._wait(soon) < timedelta(seconds=91)
    assert calling._wait(format_datetime(datetime.now(UTC) - timedelta(days=1))) == timedelta()
    assert calling._wait("soon") is None


async def test_a_lost_answer_does_not_make_a_second_comment(tickets: TicketServer) -> None:
    call = Call(HERE, {"body": "Hello. <!-- 1 -->"}, ["id"], Once("<!-- 1 -->", "gitea.issueGetComments", HERE))
    calling.LOSE_REPLY.touch()
    with pytest.raises(ConnectionError, match="its answer was lost"):
        await carry_out("gitea.issueCreateComment", call)
    assert await carry_out("gitea.issueCreateComment", call, attempt=2) == {"id": 1}
    assert len(tickets.comments[1]) == 1


async def test_a_second_attempt_does_it_when_the_first_one_did_not(tickets: TicketServer) -> None:
    call = Call(HERE, {"body": "Hello. <!-- 1 -->"}, ["id"], Once("<!-- 1 -->", "gitea.issueGetComments", HERE))
    tickets.write(1, "demo", "something else")
    assert await carry_out("gitea.issueCreateComment", call, attempt=2) == {"id": 2}


async def test_nothing_is_done_twice_when_nobody_can_tell(tickets: TicketServer) -> None:
    with pytest.raises(ApplicationError, match="may have been done") as error:
        await carry_out("gitea.issueCreateComment", Call(HERE, {"body": "Hello"}), attempt=2)
    assert error.value.non_retryable and not tickets.comments[1]
    closing = Call(HERE, {"state": "closed"}, ["state"], repeatable=True)
    assert await carry_out("gitea.issueEditIssue", closing, attempt=2) == {"state": "closed"}


async def test_a_product_that_is_away_gives_a_short_reason(tickets: TicketServer) -> None:
    await calling.products()["gitea"].operations()
    tickets.close()
    with pytest.raises(ApplicationError, match="Gitea gave no answer: ConnectError") as error:
        await carry_out("gitea.issueGetIssue", Call(HERE))
    assert not error.value.non_retryable and error.value.__cause__ is None


@pytest.mark.parametrize("name", ["gitea.nothing", "nobody.issueGetIssue", "gitea"])
async def test_an_unknown_operation_is_final(tickets: TicketServer, name: str) -> None:
    with pytest.raises(ApplicationError, match="nothing is called") as error:
        await carry_out(name, Call())
    assert error.value.non_retryable


async def test_a_wrong_argument_is_final(tickets: TicketServer) -> None:
    with pytest.raises(ApplicationError, match="issueGetIssue needs index") as error:
        await carry_out("gitea.issueGetIssue", Call({"owner": "demo", "repo": "checkout"}))
    assert error.value.non_retryable and not tickets.requests


# ------------------------------------------------------------------------------------------------ the webhooks


def test_only_a_signed_delivery_is_opened() -> None:
    body = json.dumps({"action": "opened"}).encode()
    headers = {hooks.SIGNATURE: hooks.sign("both", body), hooks.EVENT: "issues", hooks.DELIVERY: "d1"}
    news = hooks.open_news("both", headers, body)
    assert (news.id, news.event) == ("d1", "issues.opened")
    for secret, sent in (("other", body), ("both", body + b" "), ("", body)):
        with pytest.raises(PermissionError):
            hooks.open_news(secret, headers, sent)
    with pytest.raises(PermissionError):
        hooks.open_news("both", {}, body)
