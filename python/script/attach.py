"""Point this at a script, and every call to one of the script's functions becomes a step in Temporal.

    python -m script.attach script.release:release                  a worker for the function ``release``
    python -m script.attach script.release:release --start 2.4      run it

The script is not changed. The wrapper reads it (``inspect``): the public functions next to the one that is run are its
steps, and their descriptions and arguments are the labels. It works like Temporal's own recovery. To run step 4, the
script runs from its first line; steps 1 to 3 return what was recorded, step 4 is carried out, and at the call to step
5 it is stopped. So a script that is in the middle of a loop when its computer dies goes on in the middle of the loop.

The rules are those of a workflow: what the script does between its steps must give the same result each time, and
what a step takes and returns must be plain data. Each step receives the results before it, so this is for scripts of
tens of steps, not thousands.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import asyncio
import functools
import importlib.util
import inspect
import json
from collections.abc import Callable
from dataclasses import dataclass, field
from types import ModuleType
from typing import Any

from temporalio import activity, workflow
from temporalio.client import Client, WorkflowHandle
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from blocks.policy import step_options
    from blocks.runner import run_worker, worker_parser
    from blocks.work import heartbeats
    from tour.shared import connect

TASK_QUEUE = "script"

STEP_SECONDS = 600
"""How long one step of a script may take. A worker that dies is noticed in seconds all the same: it heartbeats."""


@dataclass
class Done:
    """One step that was carried out, and what it returned."""

    step: str
    output: Any = None


@dataclass
class Progress:
    """Where the script stands: the step just done, and the one it comes to next, or its result at the end."""

    done: Done | None = None
    next: str = ""
    result: Any = None


@dataclass
class Job:
    """A script to run: its arguments, and the first step it comes to."""

    arguments: list[Any] = field(default_factory=list)
    first: str = ""


class _Stop(BaseException):
    """Leaves the script at a step. It is not an ``Exception``, so the script's own handlers let it through."""


class _StepError(BaseException):
    """Leaves the script because a step failed: Temporal tries the step again, not the script."""


class Script:
    """A function of some module, whose calls to that module's other functions are steps."""

    def __init__(self, target: str) -> None:
        """Read the script and find its steps.

        Args:
            target: What to run, written ``package.module:function``.

        Raises:
            ValueError: The module has no public functions besides the one to run.
        """
        self.module, _, self.entry = target.partition(":")
        steps = self.steps(self._load())
        if not steps:
            raise ValueError(f"{self.module} has no public functions besides {self.entry}")
        self.names = list(steps)

    def steps(self, module: ModuleType) -> dict[str, Callable[..., Any]]:
        """Find the public functions that the module itself defines, without the one that is run.

        Args:
            module: The script's module.

        Returns:
            The functions by name.
        """
        return {
            name: function
            for name, function in inspect.getmembers(module, inspect.isfunction)
            if function.__module__ == self.module and name != self.entry and not name.startswith("_")
        }

    def _load(self) -> ModuleType:
        """Load a fresh copy of the module, so that several runs at once do not get in each other's way."""
        spec = importlib.util.find_spec(self.module)
        if spec is None or spec.loader is None:
            raise ModuleNotFoundError(self.module)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def advance(self, arguments: list[Any], recorded: list[Done], *, carry_out: bool = True) -> Progress:
        """Run the script from the top, up to the step after the recorded ones, and carry that one out.

        Args:
            arguments: The arguments of the function that is run.
            recorded: The steps that are done, with what they returned.
            carry_out: Whether to carry out the next step, or only say which it is.

        Returns:
            The step that was done and the one that follows, or the script's result.

        Raises:
            ApplicationError: The script itself gave up. Running it again would not help.
        """
        module = self._load()
        replay = _Replay(recorded, carry_out)
        for name, function in self.steps(module).items():
            setattr(module, name, replay.attach(function))
        try:
            result = getattr(module, self.entry)(*arguments)
        except _Stop as stop:
            return Progress(replay.done, next=str(stop))
        except _StepError as error:
            raise error.__cause__ or error from None
        except (Exception, SystemExit) as error:  # the script itself gives up: running it again would not help
            raise ApplicationError(f"the script stopped: {error}", type="ScriptStopped", non_retryable=True) from error
        return Progress(replay.done, result=result)


class _Replay:
    """One run of a script: which step it is at, and what to do when it comes to one."""

    def __init__(self, recorded: list[Done], carry_out: bool) -> None:
        """Start at the script's first step.

        Args:
            recorded: The steps that are done, with what they returned.
            carry_out: Whether to carry out the next step, or only say which it is.
        """
        self._recorded = recorded
        self._carry_out = carry_out
        self._position = 0
        self._inside = False
        self.done: Done | None = None

    def attach(self, function: Callable[..., Any]) -> Callable[..., Any]:
        """Put the replay in front of one of the script's functions.

        Args:
            function: The function to wrap.

        Returns:
            A function that replays the step, carries it out, or stops the script there.
        """

        @functools.wraps(function)
        def step(*args: Any, **kwargs: Any) -> Any:
            """Stand in for the script's function.

            Args:
                *args: The arguments the script gave.
                **kwargs: The named arguments the script gave.

            Returns:
                What the step returned, now or when it was recorded.
            """
            if self._inside:  # a step that calls another function is one step
                return function(*args, **kwargs)
            return self._step(label(function, args, kwargs), functools.partial(function, *args, **kwargs))

        return step

    def _step(self, name: str, call: Callable[[], Any]) -> Any:
        """Replay a recorded step, carry out the next one, or stop the script there.

        Args:
            name: The step's label.
            call: Carries the step out.

        Returns:
            What the step returned.

        Raises:
            ValueError: The recorded step is another one, so the script was changed during the run.
        """
        number = self._position
        self._position += 1
        if number < len(self._recorded):
            before = self._recorded[number]
            if before.step != name:
                raise ValueError(f"step {number + 1} was {before.step!r} and is now {name!r}; was the script changed?")
            return before.output
        if self.done or not self._carry_out:
            raise _Stop(name)
        self._inside = True
        try:
            output = json.loads(json.dumps(call()))  # what Temporal will hand back later is what the script sees now
        except Exception as error:
            raise _StepError from error
        finally:
            self._inside = False
        self.done = Done(name, output)
        return output


def label(function: Callable[..., Any], args: tuple[Any, ...], kwargs: dict[str, Any]) -> str:
    """Describe a call in words: the first line of the function's description, and the arguments.

    Args:
        function: The function that is called.
        args: The arguments of the call.
        kwargs: The named arguments of the call.

    Returns:
        The step's label.
    """
    title = (inspect.getdoc(function) or function.__name__).splitlines()[0].rstrip(".")
    given = inspect.signature(function).bind(*args, **kwargs).arguments
    text = f"{title} ({', '.join(str(value) for value in given.values())})" if given else title
    return text if len(text) <= 100 else text[:99] + "…"


class Steps:
    """The activity, bound to the one script this worker runs."""

    def __init__(self, script: Script) -> None:
        """Bind the activity to a script.

        Args:
            script: The script whose steps this worker carries out.
        """
        self._script = script

    @activity.defn
    async def run_step(self, arguments: list[Any], recorded: list[Done]) -> Progress:
        """Carry out the script's next step.

        Args:
            arguments: The arguments of the function that is run.
            recorded: The steps that are done, with what they returned.

        Returns:
            The step that was done and the one that follows, or the script's result.
        """
        async with heartbeats():
            return await asyncio.to_thread(self._script.advance, arguments, recorded)


@workflow.defn
class ScriptWorkflow:
    """One run of a script, kept by Temporal."""

    @workflow.run
    async def run(self, job: Job) -> Any:
        """Step through the script.

        Args:
            job: The arguments, and the first step.

        Returns:
            What the script returns.
        """
        recorded: list[Done] = []
        progress = Progress(next=job.first)
        while progress.next:
            progress = await workflow.execute_activity_method(
                Steps.run_step, args=[job.arguments, recorded], **step_options(STEP_SECONDS, progress.next)
            )
            if progress.done:
                recorded.append(progress.done)
        return progress.result


async def start(client: Client, target: str, workflow_id: str, *arguments: Any) -> WorkflowHandle[ScriptWorkflow, Any]:
    """Run a script through Temporal.

    Args:
        client: The connection to Temporal.
        target: What to run, written ``package.module:function``.
        workflow_id: The id of the run.
        *arguments: The arguments of the function that is run.

    Returns:
        The started workflow's handle.
    """
    first = Script(target).advance(list(arguments), [], carry_out=False).next
    job = Job(list(arguments), first)
    return await client.start_workflow(ScriptWorkflow.run, job, id=workflow_id, task_queue=TASK_QUEUE)


def main() -> None:
    """Run a worker for a script, or start the script."""
    parser = worker_parser("Run a script as a Temporal workflow.", default_name="script")
    parser.add_argument("target", help="package.module:function")
    parser.add_argument("--start", nargs="*", metavar="ARGUMENT", help="run it with these arguments, and wait")
    args = parser.parse_args()
    if args.start is not None:
        asyncio.run(_start(args.target, args.start))
        return
    script = Script(args.target)
    print(f"steps found in {script.module}: {', '.join(script.names)}", flush=True)
    activities = [Steps(script).run_step]
    asyncio.run(
        run_worker(connect, task_queue=TASK_QUEUE, workflows=[ScriptWorkflow], activities=activities, args=args)
    )


async def _start(target: str, arguments: list[str]) -> None:
    """Run a script from the command line, and print its result.

    Args:
        target: What to run, written ``package.module:function``.
        arguments: The arguments of the function that is run.
    """
    handle = await start(
        await connect(), target, f"script-{target.partition(':')[2]}-{'-'.join(arguments)}", *arguments
    )
    print(f"started {handle.id}")
    print(await handle.result())


if __name__ == "__main__":
    main()
