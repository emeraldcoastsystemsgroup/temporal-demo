# Live code

[Back to the front page](../README.md)

![An incident: the model advises, plain code checks the advice, and a person decides](live-code.webp)

http://localhost:8400 shows a program on the left and the time it takes on the right. The line that runs now is lit.
Save a change to the file and the page starts a worker with the new code; the run carries on.

| Program | What it does | Buttons |
|---|---|---|
| `python/live/order.py` | Charge, reserve, a person's approval for large orders, ship | **Order $120**, **Order $5,000**, **Switch the carrier off** |
| `python/live/release.py` | A release of the checkout service: test it, a model's advice, a person's yes, deploy, check production, take it back if it fails | **Release a small fix**, **Release sales tax (1.5.0)** |
| `python/live/incident.py` | An incident: collect the evidence, a model's advice, plain checks on that advice, a person's yes, the fix, the proof | **Ship a bad release by hand**, **Jam the database connections** |

Every program also has **Kill the worker**, **Start a worker** and **Add a bug**. `/?program=release` and
`/?program=incident` open a program directly.

* **The release and the rollback are real.** The checkout service (`services/checkout.py`) runs in Kubernetes, in the
  namespace `shop` (`k3s/shop.yaml`). The page's account there may look at that namespace and change that one
  deployment, nothing else.
* **The model only advises.** It gets two lists, the log and the releases, and answers in a fixed shape. It has no
  account and no tools. Plain code checks its advice (`python/live/advice.py`), and a person decides. Without the model,
  the programs go on without advice.
* **The Customers row** comes from a test order that the page places twice a second, so the chart shows how long
  customers had errors.

`python -m demo.stage` puts everything back to the start: the model and the carrier on, no bug in the files, no open
runs, the checkout on version 1.4.1. `python -m tools.same_question` asks the model one question ten times and counts
its answers.
