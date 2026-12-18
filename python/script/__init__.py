"""An ordinary script, made durable without changing it.

``release.py`` is the script: it calls its own functions one after another and knows nothing about Temporal.
``attach.py`` is the wrapper: pointed at a script, it finds the functions and makes every call to one a Temporal step.

    python -m script.release 2.4                                    the script alone
    python -m script.attach script.release:release                  a worker for it
    python -m script.attach script.release:release --start 2.4      run it through Temporal

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""
