"""The smallest real shape: five existing API calls chained into one durable process.

Modules:
    processes   the existing code, which knows nothing about Temporal
    activities  wrapper 1: each call becomes an activity (a decorator and one line)
    workflow    wrapper 2: the chain itself, written the way you would write it anyway
    worker      runs both: ``python -m pipeline.worker``
    start       runs one contract: ``python -m pipeline.start acme``

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
