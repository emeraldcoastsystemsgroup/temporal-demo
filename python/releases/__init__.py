"""Changing a process while it runs: one invoice workflow, two versions of its code, both safe ways to release it.

* **Worker Versioning** (``worker.py``, ``deploy.py``): each worker says which version it runs. A running invoice
  stays on the version it started on; new invoices get the current one; the old workers drain and stop.
* **Patching** (``v2_patched.py``): one version of the code that follows the old path for invoices that started on
  it, for processes too long-lived to wait for.
* ``check.py`` replays a running invoice's history against new code before any release, and catches an edit that
  would break it (``v2.py`` without versioning is exactly such an edit).

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
