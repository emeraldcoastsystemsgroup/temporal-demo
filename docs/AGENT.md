# The agent chat

[Back to the front page](../README.md)

![The agent asks before it places an order](agent-chat.webp)

http://127.0.0.1:8400/chat is a chat with an agent that writes and runs programs and works with the demonstration's
order system. The agent's loop is a Temporal workflow: send the context to the model, run the tools the model asks
for, add what came back to the context, and again, until the model answers without asking for a tool. One round is an
**agentic turn**. Nothing else runs the loop: there is no agent program beside the workflow.

| Temporal | What it is | Its id or task queue |
|---|---|---|
| `ConversationWorkflow` | The conversation. A post arrives by the update `post`; `stop` cancels the post being answered | `chat-<conversation>` |
| `PostWorkflow` | One post, a child of the conversation: the loop itself | `post-<conversation>-<number>` |
| `call_model` | An activity: one request to the model, with the tools on offer | `agent` |
| `run_tool` | An activity: one ordinary tool, in the conversation's sandbox | `agent` |
| `shop_order`, `shop_decide` | Activities that change something in the order system, after a person agreed | `agent-privileged` |

So a post's history has one activity for each model call and one for each tool, in the order they happened. That is
what the pages read: the steps, their times, their retries and their results.

| Panel | What it answers |
|---|---|
| Conversations | Every conversation Temporal still has; press one to open it again. Coming back to the page opens the last one |
| What does Temporal see? | The post's workflow: its activities, retries and decisions, with two buttons that break things |
| What goes back and forth? | The request the model was sent last: how many tokens of how many the model can read, and every message in it. A line marks where each turn began, with the tokens it sent and got back. Open a message to read all of it |
| What is the agent doing? | The newest post turn by turn, read from its history: what the model said and the tools it asked for, and how far each tool is |
| Which files did it make? | The files in this conversation's workspace; press one to read it |
| What did Temporal store? | One record for each finished activity: a model call with its whole request, as a tree that folds, and its answer; a tool with everything it printed |
| Who is doing the work? | The worker processes and their console |

Things to try:

* **Write a Python program that prints the first ten primes, run it, and tell me the last one.** Three model calls and
  two tools between them: write the file, run it, answer. Each model call's request is the one before, plus the
  model's answer and the tools' results.
* **Crash the worker** while the agent works. The step it was running, a model call or a tool, is tried again on
  another worker in about three seconds, when its heartbeats stop. A step that had finished is not run again, so no
  model call is made, or paid for, twice.
* **Take the model down**, post, wait, and **Bring the model back**. The model call fails with 503, and Temporal tries
  it again by its retry policy (1, 2, 4, 8, then every 10 s) for as long as it takes. The same request is sent each
  time. A request the model refuses (400, 401, 404 and the like) is not tried again: the post ends with the reason,
  and the conversation takes the next post.
* **Stop** a post that takes too long. The post's workflow is cancelled, which cancels the model call or the tool that
  runs, and the conversation takes the next post.
* Post something, then choose **another model** in the list below the box, and ask about it. The conversation goes on:
  the next model gets the same messages. Each answer says who gave it.
* **Order 2 laptops for $2,400.** Placing an order needs a person, so the post pauses with Approve and Decline.

## Asking a person, and the privileged task queue

`shop order` and `shop decide` change something in the order system. Before one runs, `PostWorkflow` asks a person
with `HumanTask` (`python/blocks/human.py`): the query `awaiting` shows the question, and the update `decide` answers
it, with a validator that refuses an answer that is not offered before anything reaches the history. Nobody answering
for ten minutes is a no. Either no tells the model `The person declined this. Do not try it again.`

After a yes, the step runs on its own task queue, `agent-privileged`. Its worker (`python -m agent.worker
--privileged`) registers those two activities and nothing else, and the agent's own worker does not register them at
all: `run_tool` refuses them. So the process that holds the order system's rights is a separate one, and a mistake in
the agent's ordinary steps cannot place an order. The question to a person is the guard against the model's mistakes;
the task queue is the guard against everything else that runs on the agent's worker.

## Large values beside the history

Temporal stores at most 2 MB in one value and 50 MB in one workflow's history, by default
([limits](https://docs.temporal.io/self-hosted-guide/defaults)), and a conversation's context only grows. So no context
travels in the history. Each model call writes the request it sends, and the messages after its answer, to a
content-addressed store (`python/agent/blobs.py`), and returns references to them. A tool's output, or a tool call's
arguments, longer than 4,000 characters is kept there too, and the history has its beginning and a reference.

A reference is a `BlobRef`: the value's SHA-256, a key epoch, and the conversation it belongs to. The files are
`python/agent/state/blobs/<conversation>/<sha256>`. A value is written once, never changed, and checked against its
name when it is read back. The key epoch is 0, which means in the clear; it is there so that the values can be
encrypted for each conversation, with keys that rotate, without another change to the workflow.
[An agent's data, by handle](HANDLES.md) shows how: the same store and the same `BlobRef`, with each agent's values
sealed under its own keys, an epoch for each key, and only the agent's own worker able to open them.

The pages, the comparisons and the replay tests read the values back through the same references. Every activity is
stateless: what it needs is in its input or in that store, so any worker on this computer can take any step.

## The list of conversations

There is no table of conversations. Each conversation's workflow is started with a **memo** that holds the first
words of the post, and Temporal returns memos with its search results, so one search makes the whole list
(`demo/chat_store.py`). A conversation that nobody writes to for a day ends. A long one starts afresh with
continue-as-new, and takes its posts, its log and its context with it. Temporal deletes a finished workflow when its
retention is over; `bin/cluster up` sets that to 30 days. A product that must keep conversations longer would write
them to a database of its own.

## Workspaces

Every conversation has one folder, `python/agent/state/work/<conversation>`, made with its first tool. The tools see it
as `/work`, and what they write to `/tmp` goes there too, so a file one post made is there for the next.

## The sandbox

Every tool that works in the workspace (the shell, reading, writing and listing files) runs in
[bubblewrap](https://github.com/containers/bubblewrap), one sandbox for each call (`python/agent/sandbox.py`): the
system's programs read-only, the conversation's workspace as the only place to write, no network, and none of your
files. Nothing in there can reach the model's keys, Temporal or the order system. A shell command may run for two
minutes; the sandbox dies with the worker that started it. The order system's commands are not in the sandbox at all:
they are activities of their own.

### Let bubblewrap make its sandbox

Ubuntu 24.04 and later stop programs from making the kind of sandbox bubblewrap makes, unless an AppArmor profile
allows the program (`kernel.apparmor_restrict_unprivileged_userns = 1`). Then the chat page and `./bin/setup` say
that the chat is off and why; every other part of the demonstration works. To allow bubblewrap, and only bubblewrap,
save this as `/etc/apparmor.d/bwrap`:

```
abi <abi/4.0>,
include <tunables/global>

profile bwrap /usr/bin/bwrap flags=(unconfined) {
  userns,
}
```

and load it with `sudo apparmor_parser -r /etc/apparmor.d/bwrap`. Its effect: `/usr/bin/bwrap` may create user
namespaces, as it may on a system without the restriction; every other program stays restricted. To take it back:
`sudo apparmor_parser -R /etc/apparmor.d/bwrap`, then delete the file. The chat page tries a sandbox each time it
loads, so a reload shows the chat on.

## Choosing the model

The list below the box chooses the model for the next post. It can change in the middle of a conversation: the next
model gets the same messages. The choice is part of the post's input, so the history says who answered.

**Other providers…** next to the list sets up one more. Choose the provider, type its key or its address, choose a
model, or type a name the list does not have. **Try it and use it** makes one small call; the model joins the lists
when it answers. The Performance page has the same button, and compares what another model would have done with the
same inputs, how long it took and, where its price is known, what it cost; once a month the best one can become the default
([Performance](PERFORMANCE.md)).

`python/agent/providers.toml` names 26 providers that speak the chat-completions API, and `call_model` calls each of
them directly. Everything is kept in one file, `.env`. `.env.example` lists every setting. The quickest way to make one
is from keys you already have:

```bash
source .venv/bin/activate
python -m tools.make_env --from ~/another-project/.env      # more than one --from is fine
```

It knows the 26 providers by the names their keys usually have, asks each one a tiny question and switches on the
models that answered. A provider that refused stays in the file with the reason. Model servers on this computer are
found without a key. No key is printed, and only its own provider gets it. Running it again keeps what you changed.

| Setting | Meaning |
|---|---|
| `GROQ_API_KEY` | The key. Every provider has one, under its own name |
| `GROQ_MODELS` | The models on offer, with commas between them: `openai/gpt-oss-120b as gpt-oss-120b, ...` |
| `CUSTOM_URL`, `CUSTOM_API_KEY`, `CUSTOM_MODELS` | Any other server with an OpenAI-compatible `/chat/completions` address that supports streaming and tools |
| `AGENT_MODEL` | What new conversations start with |
| `AGENT_CHECK_MODELS` | What the monthly check compares. Empty: only the models on this computer, which cost nothing |

A saved key is never shown again, and it has to be typed again when the address it is sent to changes. A change counts
at once: every model call reads the list again.

The keys are read by `call_model` on the worker, when it calls the model, so they never enter a workflow's history or
the sandbox. The contexts do not enter the history either, but they are kept in the clear in the store above, on the
worker's computer. A model that does not run on this computer is sent the whole context.

## From the command line

```bash
source .venv/bin/activate
python -m agent.worker                          # the workflows, the model calls and the ordinary tools
python -m agent.worker --privileged             # shop order and shop decide
python -m tour.worker                           # the orders that the agent places
python -m agent.start "what is in stock?"       # one post; --chat continues a conversation, --model chooses one
```
