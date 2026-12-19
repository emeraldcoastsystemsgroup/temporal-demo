# The demonstrations

[Back to the front page](../README.md)

![A purchase request paused for a manager's decision](dashboard.webp)

http://localhost:8400/demonstrations

**Durable processes**

| # | Question | What the run shows |
|---|---|---|
| 1 | What does a process look like on Temporal? | Ordinary code; each step's result becomes an event, and the history is the process's state |
| 2 | What happens if a server dies in the middle of a payment? | `kill -9` during the charge; Temporal notices the missing heartbeat in 3 s and another worker retries; the bank's idempotency key keeps it to one charge |
| 3 | What if a system we call is down? | The carrier API returns 503; the retry policy (in code, run by Temporal) backs off until "Bring the carrier back" |
| 4 | Can a process wait for a person, and undo work if the answer is no? | A $5,000 order pauses; Approve ships it; Reject, the deadline or a cancel runs the undo steps in reverse (saga) |
| 5 | How are branches, loops and pauses written? | A purchase request: a loop over line items, a branch on the total (policy under $1,000, a manager at or over it), a pause for the decision, and a loop that polls the supplier until it confirms |
| 6 | How does it scale? | 120 orders with 1 worker, then 4: about 31 s against 8.5 s here, with no code or configuration change |
| 7 | Do we have to rewrite our existing APIs? | Five existing functions, one line of wrapper each, chained as a durable process |
| 8 | What if part of Temporal itself goes down? | `docker stop temporal-history` under a waiting order; requests fail; History restarts and the order is exactly where it was |

**AI agents**

| # | Question | What the run shows |
|---|---|---|
| 9 | What happens if a server dies while an AI agent is working? | `kill -9` on the worker while the agent uses a tool, once with Temporal inside the agent's loop and once outside; the agent works on, the next worker joins it, and no model call is repeated |
| 10 | What if the AI model is down or rate-limited? | The model answers 503; the retry policy repeats the turn with the same context until the model is back |

**Running it for real**

| # | Question | What the run shows |
|---|---|---|
| 11 | Can we change the code while processes are running? | Worker Versioning: invoices started on version 1 finish on version 1, new ones start on version 2, and version 1's worker stops once nothing is pinned to it |
| 12 | How do we know a change is safe before it ships? | A running invoice's real history is replayed against three candidates: unchanged (safe), edited in place (would break it), patched (safe) |
| 13 | Can Temporal read our data? | A payroll run encrypted in the worker with AES-256-GCM: the stored history is searched for the name, number and account, and none is there |
| 14 | Does it replace cron? | A schedule every 10 s that can be run now, paused, resumed, and asked to make up the runs it missed |
| 15 | What about thousands of items at once? | 500 statements, one child process each, at most 100 at a time; a worker is killed part way; 500 are sent and none twice. A statement that fails for good is counted, and the others go on |

Decisions are made with the buttons on the process view: they appear on any workflow that is waiting for a person.

## Reading encrypted processes in Temporal's Web UI

Open a `payroll-...` process at http://localhost:8233: its input and result are ciphertext. To read them, press the
glasses icon at the top right (Configure Codec Server), choose "Use my browser setting", enter
`http://localhost:8400/codec` and press Apply. The Web UI then sends what it fetched to that address, on your
computer, and shows the answer. The key is `python/payroll/state/payload.key`, or the `PAYROLL_KEY` variable (base64).
The codec routes answer only Temporal's Web UI and programs on this computer (see How it fits together).

With `CODEC_TOKEN` set in `.env`, every request to `/codec` must also carry `Authorization: Bearer <the token>`. Temporal's
CLI sends it: `bin/temporal workflow show -w <payroll id> --codec-endpoint http://localhost:8400/codec --codec-auth
"Bearer <the token>"`. The Web UI passes on only its own sign-in token, so it can use the codec server then only when it
signs people in with the same tokens. That is how it is done in production: the person's token from the company's
sign-in, and their right to read that namespace, checked by the codec server.

What the codec does not hide: workflow ids and types, task queues, times and search attributes stay readable to anyone
who can read the namespace. Only the values are encrypted: inputs, results, signals and failures.

Keys are rotated with a keyring, the same in Python and Java (`python/blocks/codec.py`, `java/blocks/Codec.java`).
`PAYROLL_KEY` is the active key in base64 and seals everything from then on, `PAYROLL_KEY_ID` its name, and
`PAYROLL_KEY_RETIRED` lists the retired keys as `name=base64,name=base64`. Each value names the key that sealed it, so a
payroll run that started before the rotation still replays after it, as long as its key is among the retired ones.
`tests/test_platform.py` replays such a run, with the retired key and without it.
