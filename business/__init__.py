"""Three business processes that run across many systems (``services/``), none of which knows about the others.

Processes:
    order_to_cash   reserve, charge, ship, wait for the delivery, invoice; undo across systems when one says no
    onboarding      open a customer: checks side by side, an answer that comes later, reminders, a person's review
    subscription    bill every month, chase a declined card, change the plan, cancel; runs for years

Around them:
    shared      the inputs, and which worker does what (the task queues)
    activities  one call to one system each
    systems     how a call to a system is made, and which errors are worth another try
    worker      ``python -m business.worker --role general | payments | finance``

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
