"""A workflow tool that is already there, n8n, handing a process to Temporal with its own standard nodes.

n8n receives the request on a webhook and starts ``TrialRequestWorkflow`` through Temporal's HTTP API with one HTTP
Request node (``trial-request.json``). Nothing is added to n8n. From there Temporal runs the process: ``workflow.py`` is
the workflow, ``activities.py`` its steps, which call the same services the n8n nodes used to call, and ``worker.py``
runs them on any worker, in any pod.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
