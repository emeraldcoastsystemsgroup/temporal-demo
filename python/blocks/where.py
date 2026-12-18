"""``CodeLine``: lets any workflow say which line of its own code it is standing on.

A worker that is given this interceptor answers one more query, ``code_line``, for every workflow it runs. The
workflow's code does not change and does not know. The answer is the line in the workflow's own file, also while a
shared helper from another file is doing the waiting.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine
from types import CodeType
from typing import Any

from temporalio import workflow
from temporalio.worker import (
    ExecuteWorkflowInput,
    Interceptor,
    WorkflowInboundInterceptor,
    WorkflowInterceptorClassInput,
)

QUERY = "code_line"
"""The query's name."""


def line_of(coroutine: Any, code: CodeType) -> int | None:
    """Follow a paused coroutine to what it awaits, and find the last line that is in the same file as ``code``.

    Args:
        coroutine: The coroutine, paused at an ``await``.
        code: The code of the function whose file counts.

    Returns:
        The line's number, or None when no part of the chain is in that file.
    """
    line = None
    while (frame := getattr(coroutine, "cr_frame", None)) is not None:
        if frame.f_code.co_filename == code.co_filename:
            line = frame.f_lineno
        coroutine = coroutine.cr_await
    return line


class _AnswersCodeLine(WorkflowInboundInterceptor):
    """Adds the query to one workflow before its own code starts."""

    async def execute_workflow(self, input: ExecuteWorkflowInput) -> Any:
        """Add the query, then run the workflow as usual.

        Args:
            input: The workflow's function and its arguments.

        Returns:
            The workflow's own result.
        """
        task = asyncio.current_task()
        assert task is not None
        coroutine: Coroutine[Any, Any, Any] | Any = task.get_coro()
        workflow.set_query_handler(QUERY, lambda: line_of(coroutine, input.run_fn.__code__))
        return await self.next.execute_workflow(input)


class CodeLine(Interceptor):
    """The interceptor to give to a worker: ``Worker(..., interceptors=[CodeLine()])``."""

    def workflow_interceptor_class(self, input: WorkflowInterceptorClassInput) -> type[WorkflowInboundInterceptor]:
        """Name the class that wraps each workflow.

        Args:
            input: What the worker offers to workflow interceptors. Not needed here.

        Returns:
            The class.
        """
        return _AnswersCodeLine
