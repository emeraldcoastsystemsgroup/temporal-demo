"""An order application on Temporal: charge, reserve, wait for approval, ship, send a receipt.

Modules:
    shared      names, the workflow input, the connection (what every side must agree on)
    workflows   OrderWorkflow, the business process as code (deterministic, replayed)
    activities  the steps that touch the outside world (at-least-once, idempotent)
    worker      the process that runs both: ``python -m tour.worker``
    start       start one order: ``python -m tour.start``
    load        start many and time them: ``python -m tour.load``

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
