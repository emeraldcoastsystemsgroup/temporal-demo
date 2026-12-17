"""Draw one post of the agent on a time axis: each call of the model, each tool, each wait for a person.

Pure functions over what ``agent.history`` read. The picture has the shape that ``<time-chart>`` draws.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from dataclasses import asdict
from typing import Any

from agent.actions import NO_TOOL, UNEXPECTED, action_of, outcome_of
from agent.analysis import ActionCount, Pattern, times
from agent.history import PostRecord, Wait
from agent.shared import ModelCall, ToolUse

from .live_chart import Row, Segment

NOTICEABLE = 0.25
"""Gaps between two actions that are shorter than this many seconds are not drawn. The sums have them."""


def picture(post: PostRecord, now: float, names: dict[str, str]) -> dict[str, Any]:
    """Put a post on a time axis.

    Args:
        post: The post.
        now: The server's time, in Unix seconds.
        names: What people call each model.

    Returns:
        The rows and the sums.
    """
    end = post.ended
    rows = [_call(number, call, names.get(call.model, call.model)) for number, call in enumerate(post.calls, start=1)]
    rows += [_tool(tool, post.waits) for tool in post.tools if tool.began]
    open_steps = [activity for activity in post.activities if activity.ended is None]
    if not post.calls:  # recorded before the times of single actions were
        rows = [
            Row(activity.label, "done", [Segment(activity.scheduled, activity.ended, "done")])
            for activity in post.activities
            if activity.ended
        ]
    rows += [
        Row(activity.label, "running", [Segment(activity.scheduled, None, "running", "at work")])
        for activity in open_steps
    ]
    rows += [
        Row("a person decides", "person", [Segment(wait.began, None, "person", "waits for a person")])
        for wait in post.waits
        if wait.ended is None
    ]
    rows.sort(key=lambda row: row.began)
    if gaps := _gaps(rows, post.began, end):
        rows.append(Row("between the actions", "gap", gaps))
    return {
        "id": post.workflow_id,
        "began": post.began,
        "ended": end,
        "rows": [asdict(row) | {"seconds": _busy(row)} for row in rows],
        "sums": _sums(post, now),
        "health": [],
        "workers": [],
        "moments": [],
    }


def _call(number: int, call: ModelCall, name: str) -> Row:
    """Draw one call of the model: first it reads, then it writes."""
    heard = call.began + call.first
    return Row(
        f"Turn {number}: {name}",
        "done",
        [
            Segment(call.began, heard, "reading", f"reads {call.tokens_in:,} tokens"),
            Segment(heard, call.began + call.seconds, "writing", f"writes {call.tokens_out:,} tokens"),
        ],
    )


def _tool(tool: ToolUse, waits: list[Wait]) -> Row:
    """Draw one tool. While a person had to allow it, the bar is the person's."""
    segments, at, end = [], tool.began, tool.began + tool.seconds
    for wait in waits:
        stops = min(end, wait.ended or end)
        if at <= wait.began < end:
            segments += [Segment(at, wait.began, "done", tool.input), Segment(wait.began, stops, "person", "a person")]
            at = stops
    segments.append(Segment(at, end, "done", tool.input))
    outcome = outcome_of(tool)
    said = tool.output.strip().splitlines() if outcome in (UNEXPECTED, NO_TOOL) else []
    error = said[-1][:120] if said else ""
    return Row(f"{action_of(tool.name, tool.input)}: {outcome}", "done", segments, error=error)


def _busy(row: Row) -> float | None:
    """Add up a row's bars. While the last one is open there is no sum yet."""
    if row.ended is None:
        return None
    return sum((segment.ended or segment.began) - segment.began for segment in row.segments)


def _gaps(rows: list[Row], began: float, ended: float | None) -> list[Segment]:
    """Find the times at which nothing went on: Temporal between two steps, a retry, or a worker that is missing."""
    gaps, at = [], began
    for row in rows:
        if row.began - at >= NOTICEABLE:
            gaps.append(Segment(at, row.began, "gap", "nothing went on"))
        if row.ended is None:
            return gaps
        at = max(at, row.ended)
    if ended and ended - at >= NOTICEABLE:
        gaps.append(Segment(at, ended, "gap", "nothing went on"))
    return gaps


def _sums(post: PostRecord, now: float) -> list[dict[str, Any]]:
    """List where the time went, for the figures above the chart."""
    spent = times(post, now)
    if not post.calls:
        return [{"label": "Total time", "seconds": spent.total, "style": "total"}]
    parts = [
        ("Total time", spent.total, "total"),
        ("Model reads", spent.reading, "reading"),
        ("Model writes", spent.writing, "writing"),
        ("Tools", spent.tools, "work"),
        ("A person decides", spent.person, "person"),
        ("Between the actions", spent.rest, "own"),
    ]
    return [{"label": label, "seconds": seconds, "style": style} for label, seconds, style in parts]


def actions_table(counts: list[ActionCount], found: list[Pattern]) -> dict[str, Any]:
    """Describe what the model chose over many posts, for the page.

    Args:
        counts: How often each action was chosen, and how it ended.
        found: What follows in each situation.

    Returns:
        The actions and the patterns.
    """
    return {
        "actions": [
            {
                "name": count.name,
                "chosen": count.chosen,
                "seconds": count.seconds / count.chosen,
                "outcomes": count.outcomes.most_common(),
            }
            for count in counts
        ],
        "patterns": [asdict(pattern) | {"steady": pattern.steady} for pattern in found],
        "unexpected": [UNEXPECTED, NO_TOOL],
    }
