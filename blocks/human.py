"""``HumanTask``: a workflow base class that can pause for a person's decision.

A workflow that inherits it gets two handlers that any client can use, which is what lets one generic screen put
the right buttons on any waiting workflow:

* the query ``awaiting`` returns the open question and its options, or None when nothing waits for a person;
* the update ``decide`` records a person's choice and returns a confirmation. Its validator refuses a choice that
  is not one of the options, or arrives when nothing is waiting, before anything is written to the history.

An update is used rather than a signal because the caller gets an answer back: the button knows its choice was
accepted, or why it was refused.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from temporalio import workflow


class HumanTask:
    """Mixin for workflow classes: ``await self.ask_person(...)`` pauses until someone decides or time runs out."""

    def __init__(self) -> None:
        """Start with no open question."""
        super().__init__()  # the next base class of a workflow that has several
        self._question: dict[str, Any] | None = None
        self._choice: str | None = None

    async def ask_person(self, question: str, options: list[str], timeout: timedelta, on_timeout: str) -> str:
        """Pause until a person picks one of ``options``, or ``timeout`` passes; return the choice.

        While it waits the workflow holds no worker and no memory: the timer lives in the Temporal Service, so
        the wait may be minutes or months and survives any restart. On timeout it returns ``on_timeout``.

        Args:
            question: What the person has to decide.
            options: The choices they have.
            timeout: How long to wait for them.
            on_timeout: The choice to assume when nobody answered in time.

        Returns:
            The choice that was made.
        """
        self._question = {"question": question, "options": options, "timeout_seconds": timeout.total_seconds()}
        self._choice = None
        try:
            await workflow.wait_condition(
                lambda: self._choice is not None, timeout=timeout, timeout_summary=f"deadline for: {question}"
            )
        except TimeoutError:
            self._choice = on_timeout
        finally:
            self._question = None
        assert self._choice is not None
        return self._choice

    def _record(self, choice: str) -> None:
        """Record a decision that arrived by any route (the update below, or a workflow's own signals).

        Args:
            choice: What the person chose.
        """
        if self._question is not None and choice in self._question["options"]:
            self._choice = choice

    @workflow.query
    def awaiting(self) -> dict[str, Any] | None:
        """Return the open question and its options, or None when nothing waits for a person."""
        return self._question

    @workflow.update
    def decide(self, choice: str) -> str:
        """Record a person's decision.

        Args:
            choice: One of the options of the open question.

        Returns:
            A confirmation for the caller.
        """
        self._record(choice)
        return f"recorded: {choice}"

    @decide.validator
    def _validate_decision(self, choice: str) -> None:
        """Refuse a decision when nothing is waiting or the choice is not offered; nothing reaches the history.

        Args:
            choice: The choice to check.

        Raises:
            ValueError: Nothing is waiting, or the choice is not one of the options.
        """
        if self._question is None:
            raise ValueError("nothing is waiting for a decision")
        if choice not in self._question["options"]:
            raise ValueError(f"{choice!r} is not one of {self._question['options']}")
