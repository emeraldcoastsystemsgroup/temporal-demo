"""Connects products that already exist, such as a ticket system, to Temporal, without a library for each one.

Most products describe their own API in a file (OpenAPI, formerly Swagger). This package reads it, and every operation
in it becomes an activity under its own name, such as ``gitea.issueCreateComment``. Nothing is generated or copied.

Modules:
    products   the products of ``products.toml``: where each one is, and how to sign in
    describe   reads a description: what can be called, with what, and whether calling it twice is safe
    call       the one activity that carries out every operation
    shared     what a workflow uses: ``use("gitea.issueCreateComment", ...)``
    hooks      checks the signature of what a product sends, and reads it

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
