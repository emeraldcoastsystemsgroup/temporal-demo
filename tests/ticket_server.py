"""A small ticket system that speaks the part of Gitea's API that the workflow uses, over real HTTP.

Its description of itself is cut from Gitea's, so the connector reads it the same way. The tests decide who may change
the project, which answers are refused, and what people write.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

ISSUE = "/repos/{owner}/{repo}/issues/{index}"


def operation(name: str, *query: str) -> dict[str, Any]:
    """Describe one operation as Gitea does.

    Args:
        name: Its name.
        *query: The arguments that go into the address.

    Returns:
        Its part of the description.
    """
    return {"operationId": name, "parameters": [{"name": one, "in": "query"} for one in query]}


DESCRIPTION = {
    "swagger": "2.0",
    "basePath": "/api/v1",
    "paths": {
        "/repos/{owner}/{repo}/issues": {"get": operation("issueListIssues", "state", "type", "page", "limit")},
        ISSUE: {"get": operation("issueGetIssue"), "patch": operation("issueEditIssue")},
        f"{ISSUE}/comments": {"get": operation("issueGetComments"), "post": operation("issueCreateComment")},
        f"{ISSUE}/labels": {"post": operation("issueAddLabel")},
        "/repos/{owner}/{repo}/collaborators/{collaborator}/permission": {"get": operation("repoGetRepoPermissions")},
    },
}


class TicketServer:
    """One project with its tickets. ``demo`` may change it, everybody else may only write."""

    def __init__(self) -> None:
        """Start serving on a free port."""
        self.issues: dict[int, dict[str, Any]] = {}
        self.comments: dict[int, list[dict[str, Any]]] = {}
        self.refusals: list[tuple[int, dict[str, str]]] = []
        """What the next requests are refused with: the status and the headers."""
        self.requests: list[tuple[str, str]] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            """Answers the requests of the description above."""

            def log_message(self, *args: object) -> None:
                """Keep the test output quiet."""

            def answer(self) -> None:
                """Answer one request."""
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                path = self.path.partition("?")[0]
                status, headers, said = 200, {}, None
                if path == "/swagger.v1.json":
                    said = DESCRIPTION
                else:
                    outer.requests.append((self.command, path.removeprefix("/api/v1")))
                    if outer.refusals:
                        status, headers = outer.refusals.pop(0)
                        said = {"message": "not now"}
                    else:
                        said = outer.handle(self.command, path, body)
                text = json.dumps(said).encode()
                self.send_response(status)
                for name, value in headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Length", str(len(text)))
                self.end_headers()
                self.wfile.write(text)

        for method in ("GET", "POST", "PATCH"):
            setattr(Handler, f"do_{method}", Handler.answer)

        self._http = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self._http.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self._http.server_port}"

    def handle(self, method: str, path: str, body: Any) -> Any:
        """Do what one request asks for.

        Args:
            method: Its method.
            path: Its path.
            body: Its body.

        Returns:
            The answer.
        """
        if person := re.search(r"/collaborators/(\w+)/permission$", path):
            return {"permission": "owner" if person.group(1) == "demo" else "read"}
        if path.endswith("/issues"):
            return [issue for issue in self.issues.values() if issue["state"] == "open"]
        number = int(re.search(r"/issues/(\d+)", path).group(1))
        issue = self.issues[number]
        if path.endswith("/comments"):
            return self.comments[number] if method == "GET" else self.write(number, "temporal", body["body"])
        if path.endswith("/labels"):
            issue["labels"] += [{"name": name} for name in body["labels"]]
            return issue["labels"]
        issue.update(body or {})
        return issue

    def open(self, number: int, *labels: str) -> dict[str, Any]:
        """Open a ticket as the customer.

        Args:
            number: The ticket's number.
            *labels: Its labels.

        Returns:
            The ticket.
        """
        issue = {"number": number, "title": "It fails", "state": "open", "user": {"login": "sam"}}
        self.issues[number] = {**issue, "html_url": f"{self.url}/{number}", "labels": [{"name": one} for one in labels]}
        self.comments[number] = []
        return self.issues[number]

    def write(self, number: int, person: str, text: str) -> dict[str, Any]:
        """Write a comment.

        Args:
            number: The ticket.
            person: Who writes.
            text: The comment.

        Returns:
            The comment.
        """
        count = sum(map(len, self.comments.values())) + 1
        self.comments[number].append({"id": count, "body": text, "user": {"login": person}, "noise": "x" * 100})
        return self.comments[number][-1]

    def said(self, number: int) -> list[str]:
        """List what the workflow wrote into a ticket, without the marks.

        Args:
            number: The ticket.

        Returns:
            The comments, oldest first.
        """
        mine = [one["body"] for one in self.comments[number] if one["user"]["login"] == "temporal"]
        return [text.partition("\n\n<!--")[0] for text in mine]

    def close(self) -> None:
        """Stop serving."""
        self._http.shutdown()
        self._http.server_close()
