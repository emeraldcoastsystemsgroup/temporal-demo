"""What a shared queue needs when many want something from it: fairness between customers, and a limit on its speed.

Modules:
    shared    the two kinds of work, and their queues
    workflow  one workflow for each piece of work, with one step
    limits    sets how many tasks a second a queue gives out, for all of its workers, while it runs
    worker    runs one of the two: ``python -m busy.worker --part jobs``

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
