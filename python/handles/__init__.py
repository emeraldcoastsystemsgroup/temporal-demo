"""An agent's data, readable only by that agent's worker: workflow state and history carry handles, never the data.

Each agent has a keyring of its own (``keys.py``). Its data is sealed with the agent's active key and kept beside
Temporal in the agent's own folder (``sealed.py``); what travels through Temporal is a ``BlobRef``, a handle that says
where the sealed value is and which key epoch opens it. ``HandleWorkflow`` (``workflow.py``) passes the handle to one
activity on the task queue of the handle's agent (``activities.py``); only that agent's worker holds the key that
opens it, and the workflow never sees the plaintext.

    python -m handles.worker --agent a            the worker of agent a, with a's keyring and no other
    python -m handles.start --agent a "text"      seal a text, start the workflow with its handle, open the result

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
