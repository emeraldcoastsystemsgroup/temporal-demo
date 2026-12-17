"""The workflows behind the Live code page: small programs to show, break and change while they run.

Modules:
    order      an order: charge, reserve, ask a person, ship
    release    a release: test, advice from a model, a person's yes, deploy, check, take back
    incident   an incident: evidence, advice from a model, a person's yes, fix, check
    advice     what a model is asked, the shape its answer must have, and the checks on it
    steps      the activities of a release and an incident
    shop       the service they act on: a real deployment in the demonstration's own Kubernetes
    worker     runs one of the three: ``python -m live.worker --program incident``

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
