"""A push-button dashboard that demonstrates Temporal on the order application.

Modules:
    app              the web server, its JSON API (FastAPI), and the guard that refuses other web sites
    scenarios        the narrated stories each button runs against the real cluster
    workers          starts, crashes, drains and scales real worker processes
    observe          read-only views of the service: health, task queues, workflows and their history
    timeline         a workflow's history folded into steps, loops, branches, waits and decisions
    live, live_api   the Live code page: its desk (runs, workers, code changes) and its API
    live_chart       a run on a time axis: every attempt, every wait, and the sums
    stories          what the Live code page can show: an order, a release, an incident
    source           a workflow's file as the Live code page shows it, and the bug it can add
    stage            puts the demonstration back to the start: ``python -m demo.stage``
    company          the business systems, wherever they run, and their faults
    systems_api      the business page's API: the pods, what each system holds, the controls
    chat_api         the agent chat's API; chat_store reads conversations back from Temporal
    performance      one post of the agent on a time axis; performance_api is that page's API
    codec_api        the codec server for Temporal's Web UI
    static/          the pages themselves (HTML, CSS, JavaScript; no build step)

Run it with ``python -m demo`` and open http://127.0.0.1:8400.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
