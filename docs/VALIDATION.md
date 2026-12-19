# What has been checked

[Back to the front page](../README.md)

These are the results for version 1.0.0, measured on 17 December 2026. Nothing here is estimated, and the last section
says what was not checked.

## On a machine that had never seen the project

Ubuntu 24.04 with the packages the front page asks for and nothing else: a container with 8 processors and 10 GB of
memory, on an ARM64 computer. The repository was cloned and one command was run.

| What was run | Result |
|---|---|
| `./bin/demo`, with every download and image build | Every page ready in 2 min 54 s |
| `./bin/demo` again, with everything running | Ready in 28 s |
| `./bin/demo check` | 776 tests passed, 66 skipped, none failed; lint, types and formatting clean; 3 min 6 s |
| `./bin/demo test --business` | 11 of 11 demonstrations and 16 of 16 business tests passed, in 4 min 52 s |
| `./bin/demo stop`, then `./bin/demo` | Stopped in 3 s, and ready again in 41 s |

`./bin/demo test` drives the pages over HTTP, against the real Temporal Service and real worker processes, and fails
when a run does not end as it should:

| Demonstration | What has to happen | Seconds |
|---|---|---|
| `happy` | An order is charged, reserved, shipped and receipted | 6.5 |
| `crash` | The worker is killed with `SIGKILL` while the card is charged; another finishes the order, and the card is charged once | 21.6 |
| `outage` | The carrier answers 503 and then recovers; the order ships | 8.0 |
| `approval` | Nobody answers, the timer runs out, and the order is undone | 12.1 |
| `purchase` | A loop over the items, the branch that approves by policy, and a loop until the supplier confirms | 10.1 |
| `pipeline` | Five ordinary functions as one durable process | 6.0 |
| `deploy` | A running invoice stays on version 1 while new ones start on version 2 | 18.6 |
| `check` | The replay check refuses a change that would break a running invoice | 1.5 |
| `encryption` | Temporal's own database holds only encrypted payroll data | 3.0 |
| `schedule` | A report runs by its schedule; the schedule is run by hand, paused, resumed and asked to make up missed runs | 13.0 |
| `batch` | 30 statements, one child workflow for each | 9.1 |

`--business` adds every test of the business page (`everything` in `demo/scenarios/pods.py`), 16 when this was run. They
lose answers, stop services, kill workers in the middle of a process and send messages twice, in Kubernetes. After each
one, every system is asked what it holds, and the records have to agree.

Seven were added later: a split network, a power cut of the database, and five for the ticket system. All 23 passed on the
workstation below, in 5 min 33 s. They have not been run on the clean machine.

Four more came with the training page, on 18 December 2026: `train-found`, `train-corrected`, `train-named` and
`train-crash`. All four passed on the workstation below, with the language model on its graphics card (70 to 134 s
each) and with the small trainer (17 to 40 s each). They are not part of `./bin/demo test`, and have not been run on
the clean machine. [What each one measured](TRAINING.md#on-the-page).

## By hand on that machine

With a local model (Qwen3.6 35B, served by vLLM) for the chat:

| What was done | What happened |
|---|---|
| 120 orders with one worker, then with four | 31.0 s, then 8.5 s |
| Temporal's History service stopped during an order | The order waited, and went on when the service was back |
| The agent's worker killed in the middle of a turn | The turn went on elsewhere, and no model call that had finished was made again |
| The model switched off during a turn | The turn retried until the model was back |
| bubblewrap without its AppArmor profile | `./bin/demo` goes on, and the chat says it is off and why. With the profile it works |

## The local gate

`bin/check` runs Ruff (lint, docstrings, formatting), mypy in strict mode, every test and Prettier.

| Where | Passed | Skipped | Failed |
|---|---|---|---|
| A workstation with all the agent harnesses installed (ARM64, 20 processors) | 1,008 | 0 | 0 |
| The clean machine | 776 | 66 | 0 |
| The same workstation on 18 December 2026, with the training page | 1,097 | 5 | 0 |
| The same, with the training workflow in TypeScript built | 1,109 | 5 | 0 |
| The same, with the workflow in Java built as well | 1,120 | 5 | 0 |
| The same, with the Python packages moved into `python/` | 1,123 | 5 | 0 |
| The same, with the building blocks, the order process and the training workflow in Java, each tested in every pairing of the two languages | 1,179 | 5 | 0 |
| The same, with eleven of the fifteen features in Java and a choice of language on the pages. One test compared the Java wrapper's line with an order of names Python does not print; corrected, and its file run again: 21 passed | 1,435 | 5 | 1 |
| The same, with all fifteen features in Java. Two tests failed: the list of files written by others named the Windows startup script in other words than the script uses, and one ticket test in nine wrote its next comment before the workflow had gone on, so that run's history had one timer more. Both corrected; the ticket test now waits until the workflow has gone on, and its file ran three times: 27 passed each time, and the convention tests 676 passed | 1,762 | 5 | 2 |
| The same, with the language at the start of every address (`/python/...`, `/java/...`) in place of a header, and a worker asked to stop no longer counted as ready. Two tests of the smoke tool still read the header; corrected, and their file run again: 6 passed | 1,764 | 5 | 2 |
| The same, with a keyring for the encryption in both languages, histories read through the codec, and a token for the codec server | 1,773 | 5 | 0 |
| The same, with n8n handing the trial request to a workflow of its own through Temporal's HTTP API, and nothing loaded into n8n. A first run failed on two crash files of Java workers that a build had changed under them; the build now moves new files into place | 1,761 | 5 | 0 |
| The same, with the release script's functions as activities and its order as a workflow, in place of the wrapper that ran the script from its first line. Two cases of the agent's crash test in Java pairings failed (the crashed harness's answer came back empty); run again alone, all four pairings passed. That test goes with the outside agents in the next change | 1,746 | 5 | 2 |
| The same, with the agent's loop run by the workflow in both languages, in place of the outside agents. Fewer tests: those of the outside agents went with them. A first run hung after the agent's tests: one of them left the shared test server unable to skip time, and now has a server of its own | 1,540 | 5 | 0 |
| The same, with handles: each agent's data sealed under its own key, only handles in workflow state and history, and keys rotated by epoch, in both languages | 1,577 | 5 | 0 |

On the clean machine the skipped tests are those of the Codex, Cline and Antigravity harnesses: separate programs that
setup does not install. The five skipped on 18 December are the tests of the trainer of a language model, which the
project's own Python cannot run; in a Python with `torch` on that workstation all five passed. The tests that
compare the workflow in TypeScript and in Java with the one in Python, seven for each language, need that language's
runtime and its built worker, and are skipped without them.

What the tests cover, beyond each page's and each step's own:

- **Replay.** The histories in `tests/histories/` are replayed against the code as it is.
- **Cancel at every point of an order.** `tests/test_cancel.py` cancels it while each step is running, for steps that
  hear of the cancel and for steps that finish first. What was charged is refunded, what was reserved is released, and
  a parcel that has gone is not taken back.
- **The sandbox.** The agent's tools run in it for real, with a scripted model server in place of the model.
- **The documents.** Every link, section and file name in them has to exist.

One case has no automatic test: a cancel while a step waits for its next attempt. The SDK's time-skipping test server
never ends such a run. It was checked by hand against the Temporal CLI's development server, where the order ended
cancelled and refunded.

## What has not been checked

- **x86-64.** Every run was on ARM64. All the images are published for x86-64 too, and setup has that download and its
  checksum, but the project has not been run on x86-64.
- **Temporal Cloud.** The settings for it are there; no run was made against it.
- **macOS and Windows.** The front page says what they need (a Linux virtual machine, or WSL2); neither was tried.
- **Hosted models, by a repeatable test.** The tests use a scripted model server. A chat with a provider's model needs
  your key, and its answers differ from run to run.
