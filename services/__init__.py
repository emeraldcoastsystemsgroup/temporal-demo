"""Small microservices. The first seven each have an API and a database that only they can open.

    inventory   what is in the warehouse, and what is reserved for whom
    payments    charges and refunds; needs an API key that only the payments worker has
    shipping    parcels; tells us later, by a message, that one was delivered
    customers   the customer records and the plan each one is on
    identity    an outside provider's identity checks; the answer arrives later, by a message
    notices     e-mail to customers
    ledger      the finance system; it is not in the cluster and can only be reached from its own computer
    webhooks    no database: it turns the others' messages into signals to the workflows they are about
    checkout    no database: a shop's checkout, two versions and a fault; the Live code page releases and repairs it

``python -m services <name>`` runs one. ``base`` is what they have in common, and what can go wrong with them.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
