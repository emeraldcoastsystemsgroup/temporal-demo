"""Reusable building blocks for workflows, activities and workers in this project.

Modules:
    policy   the standard timeouts, heartbeat and retry policy for a step
    human    ``HumanTask``: a workflow base class that can pause for a person's decision
    inbox    ``Inbox``: a workflow base class for messages from other systems, each counted once
    undo     ``Undo``: take back what a process has done, in reverse, when it cannot finish
    work     stand in for a slow call while heartbeating, in plain and async activities
    kubernetes  the demonstration's own cluster, as one namespace's account may use it
    store    a small JSON file store, safe across processes, for the pretend outside systems
    codec    encrypt everything a workflow stores, so the Temporal Service holds only ciphertext
    runner   ``run_worker()``: the one way every worker starts, polls and stops
    settings the application's settings: the ``.env`` file, or the environment
    where    ``CodeLine``: an interceptor that lets any workflow say which line of its code it stands on

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
