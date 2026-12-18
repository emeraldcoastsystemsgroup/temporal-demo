"""A purchase request: one workflow with a loop, a branch and a pause for a person.

    loop 1   check each line item (for each)
    branch   total under the limit: approved automatically; at or over it: ask a manager
    pause    wait for the manager's decision (a button on the watch screen, or ``bin/temporal workflow update``)
    loop 2   after ordering, check with the supplier until it confirms, waiting between checks (until)

Modules:
    shared      names, the request's shape, the approval limit
    workflows   PurchaseWorkflow
    activities  the steps that call the pretend inventory, approvals, ordering and supplier systems
    worker      ``python -m purchase.worker``
    start       ``python -m purchase.start --items 3 --unit-price 400``

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
