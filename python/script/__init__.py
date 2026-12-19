"""An ordinary script, made durable with Temporal's own building blocks and without changing it.

``release.py`` is the script: it calls its own functions one after another and knows nothing about Temporal.
``activities.py`` makes each of those functions an activity, one line apiece, and ``workflow.py`` calls them in the
script's order with the script's one rule. Nothing reads or reruns the script: the workflow is the script's order,
written out.

    python -m script.release 2.4          the script alone
    python -m script.worker               a worker for it
    python -m script.start 2.4            run it through Temporal

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
