# Performance

[Back to the front page](../README.md)

![Where the time of one post went, and the same inputs run again](performance.webp)

http://localhost:8400/performance reads everything from Temporal's record. Nothing is measured a second time.

| Panel | What it answers |
|---|---|
| Where did the time go? | One post on a time line: the model reading, the model writing, each tool, a person's decision, and the rest; then what would make it faster |
| What would another model have done? | The inputs this post recorded, sent again to another model, turn by turn, 1, 5 or 20 times |
| Which model answers? | The default model, why it is the default, and the monthly check |
| What does the model choose? | Every action the model chose and how each one ended, counted; and what usually comes next |

## The recorded inputs on another model

Temporal's own replay returns the recorded answers and never calls a model. A comparison is a new workflow
(`python/agent/compare.py`) that sends each recorded input to both models:

* **Each turn gets its recorded input**, not what the model would have made of the turn before. So two models are
  compared on the same question every time, and one different step does not spoil the rest.
* **No tool runs.** The model's choice is compared, and nothing is ordered twice.
* **The current model gets every input again too.** A model does not always answer the same, so its own repeat rate is
  the bar the other model has to reach.
* **A tool call** is compared by its name and its arguments. **An answer in words** is compared by the default model,
  which sorts each pair into agree, contradict or incomplete. `python -m tools.check_judge` tests it on 14 pairs sorted
  by hand: it got 12 to 14 right in three runs, so a single verdict can be wrong.

Each model call keeps the request it sent beside the history (`python/agent/blobs.py`), and its activity's result has
a reference to it. `python/agent/history.py` reads each turn's request back through that reference, and the comparison
needs nothing else. The workflow that compares is given the post and the turn, never the context itself, so its own
history stays small.

## The default model

`python/agent/tune.py` is a workflow on a Temporal schedule: the 1st of every month, 03:00 America/Chicago time. It takes the last 10
recorded turns, sends each three times to every model, and changes the default only when another model

1. has at least 20 tries,
2. takes the same steps at least as often as the current model repeats its own, and
3. needs at most 80% of its time.

The page says what it decided and why. `python -m agent.tune on`, `off` and `now` do the same as the page's buttons.

## Actions with a fixed list of outcomes

`python/agent/actions.py` names every action the agent can choose and every way it can end: "check stock" ends as in
stock, sold out or no such item. An end that is not in the list is counted as unexpected, and a tool that does not exist
as "no such tool". That makes the model's choices countable.

**What comes next?** counts what the model chose after each outcome. The "at least" column is the lower end of the 95%
confidence interval (Wilson): 3 of 3 means at least 44%, 20 of 20 at least 84%. A step is called steady from 80%. A
steady step does not need a model: it could be a line of code.
