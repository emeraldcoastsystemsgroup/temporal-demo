"""Temporal around a workflow tool that is already there: n8n, unchanged.

``attach.cjs`` is loaded into n8n's process and hands every node it runs to Temporal. ``workflow.py`` is the workflow
that goes with each run, ``activities.py`` asks n8n for one step, and ``worker.py`` runs beside n8n, in the same pod.
``trial-request.json`` is an ordinary n8n workflow to show it with.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
