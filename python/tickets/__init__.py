"""A ticket that works on itself: one workflow for each ticket of a real ticket system (Gitea).

Modules:
    shared    what the workflow, its worker and the receiver of the webhooks agree on
    workflow  evidence, a model's advice, a person's answer in the ticket, the fix, and the proof
    door      brings what the ticket system sends to the ticket's workflow, and finds what it did not send
    attach    prepares the ticket system: people, a project, labels, the webhook, and the sweep every five minutes
    worker    runs the workflows: ``python -m tickets.worker``

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
