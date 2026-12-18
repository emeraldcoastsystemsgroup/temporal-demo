# The agent chat

[Back to the front page](../README.md)

![The agent asks before it places an order](agent-chat.webp)

http://127.0.0.1:8400/chat is a chat with an agent that writes and runs programs and works with the demonstration's
order system. The agent is a harness that already exists, unchanged: [OpenCode](https://opencode.ai), which comes with
the project, or Codex, Cline or Antigravity when they are installed. Temporal is put around its loop. With OpenCode
that is done with the harness's own hooks, in one file: `python/agent/opencode/plugins/temporal.ts`.

The harness goes round a loop: send the context to the model, run the tools the model asks for, add what came back
to the context, and again, until the model asks for no more tools. One round is an **agentic turn**. The switch above
the conversation chooses where Temporal goes:

| View | The workflow | The activity |
|---|---|---|
| **From inside** | One post | Each agentic turn |
| **From outside** | The whole conversation | One post, from the question to the response |

Either way the activity stores two things: the context the model was sent, as text, and what it answered. The context
is read and never changed.

| Panel | What it answers |
|---|---|
| Conversations | Every conversation Temporal still has; press one to open it again. Coming back to the page opens the last one |
| What does Temporal see? | The workflow: its activities, retries and decisions, with three buttons that break things |
| What goes back and forth? | The context that is loaded now: how many tokens of how many the model can read, and every message in it. A line marks where each turn began, with the tokens it sent and got back. Open a message to read all of it |
| What is the harness doing? | The turns as they happen, read from the harness and not stored |
| Which files did it make? | The files in this conversation's workspace; press one to read it |
| What did Temporal store? | One record for each finished activity, with its context as a tree that folds, or exactly as stored |
| Who is doing the work? | The harness, the worker processes and their console |

Things to try:

* **Write a Python program that prints the first ten primes, run it, and tell me the last one.** Three turns: write,
  run, answer. Each turn's context is the one before, plus the model's answer and the tool's result.
* The same post **From outside**: one activity, the same three turns inside it.
* **Crash the worker** while the agent works. The harness carries on, the activity's next attempt joins the work it
  finds, and no model call is made again.
* **Crash the harness.** It restarts and continues its own conversation, and only the turn that was cut off is
  repeated.
* **Take the model down**, post, wait, and **Bring the model back**. From inside, Temporal retries the turn for as long
  as its policy says. From outside, the harness retries by itself inside the one activity, as its own settings say
  (Codex and Cline: four tries, `python/agent/programs.py`); when it gives up, the post ends with an error.
* **Stop** a post that takes too long. From inside, the post's workflow is cancelled; from outside, an update stops
  the post's activity and the conversation's workflow goes on. Either way the last step tells the harness to let go,
  and the conversation takes the next post.
* Post something, then choose **another harness or another model** in the two lists below the box, and ask about it. The
  conversation goes on, and each answer says who gave it.
* **Order 2 laptops for $2,400.** Placing an order needs a person, so the process pauses with Approve and Decline.

## The two views compared

| | From inside | From outside |
|---|---|---|
| A crash repeats | The turn that was cut off | The same: the harness continues its own conversation, and the new attempt joins it |
| The model is down | Temporal's retry policy, for each turn | The harness's own retries, inside the activity |
| Temporal can limit, time and see | Each turn | Each post |
| Events in the history | Grows with the turns | Grows with the posts |
| What it asks of the harness | A hook before each model call that can wait | Only a way to start it and read the answer |

## How the hooks work

OpenCode calls `http.request` before each call to the model and `http.response` after it.

1. **Before the call**, the hook reports the turn before as finished, which completes its activity. Then it holds the
   loop until Temporal starts the next turn's activity, reads the context and lets the call go.
2. **After the call**, an error such as 503 or 429 is handed to Temporal, which fails the activity and retries it by
   its policy. The next attempt sends the same context again.
3. When the model asks for no more tools, the loop ends and so does the last activity.

## The other harnesses

| Harness | How it is wrapped | Open source |
|---|---|---|
| OpenCode | Its own hooks, in one long-running process | Yes |
| Codex, Cline | The program, unchanged: one start for each post, resumed or told what was said before | Yes |
| Antigravity | The same | No |

Codex, Cline and Antigravity have no hook that can hold a model call for as long as Temporal wants. But each can be told
where its model is, and here that is the gateway (`python/agent/gateway.py`). So the gateway does what the hooks do: it
holds the call until Temporal starts the next turn, sends it, records the context and the answer, and hands errors to
Temporal. Each program speaks its own dialect to a model: chat completions, OpenAI's responses, or Google's
`generateContent`. The gateway translates (`python/agent/dialects.py`), so every harness works with every model in the
list.

The harnesses do not know of each other. When another one goes on with a conversation, its first post starts with what
was said before. Cline cannot resume a conversation without its own screen, so it gets that with every post.

A new harness that is a program needs one class in `python/agent/programs.py`: how it is started, how it is told where
the model is, and how to find its own id for the conversation in what it prints.

## The list of conversations

There is no table of conversations. Each workflow is started with a **memo** that holds the first words of the post, and
Temporal returns memos with its search results, so one search makes the whole list (`demo/chat_store.py`). Temporal
deletes a finished workflow when its retention is over; `bin/cluster up` sets that to 30 days. A product that must keep
conversations longer would write them to a database of its own.

## Workspaces

Every conversation has one folder, `python/agent/state/work/<view>-<conversation>`, made with its first post. It is the
agent's working directory, whichever harness answers, so a file that one made is there for the next.

* The file tools refuse any path outside it.
* The shell (`python/agent/box/shell`) shows the agent only this workspace, and what it writes to `/tmp` goes there too.

## The sandbox

The harness runs in [bubblewrap](https://github.com/containers/bubblewrap): its own file system, with only the
workspaces and its own settings to write to, and no network. One socket leads out, to a
small gateway that serves the model and the `shop` command and holds the model's API key. Codex, Cline and Antigravity
run in a sandbox for each conversation, with a home folder of its own: your settings and sign-ins for these programs
are neither read nor used. The agent asks before
`shop order` and `shop decide`. That question is a guard against mistakes, not a security boundary: a program the
agent writes runs in the same sandbox as the harness and could answer it.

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

## Choosing the model and the harness

The two lists below the box choose the harness and the model for the next post. Both can change in the middle of a
conversation. The choice is part of the post's input, so the history says who answered.

**Other providers…** next to the lists sets up one more. Choose the provider, and the form shows what that provider
needs: a key, an address, or for Amazon Bedrock a region and a way to sign in. Choose a model with its context length
and its price, or type a name the list does not have. **Try it and use it** makes one small call; the model joins the
lists when it answers. The Performance page has the same button, and compares what each model would have done with the
same input, how long it took and what it cost.

The providers, their fields, their models and the prices come from [`@cline/llms`](https://github.com/cline/cline), the
library Cline itself calls models with (Apache-2.0). It is part of the installed Cline, and this project reads it from
there, so a newer Cline brings newer models. With Cline 3.0.74 there are 232 providers. `python/agent/providers.toml`
names 26 that speak the chat-completions API; the gateway calls those directly, with or without Cline. The library calls
the others: `python/agent/cline/serve.mjs` offers them over the same API on port 8420, to this computer only. It passes
a provider's refusal on as it came and never tries again by itself, because the Workflow does, where the history shows
it.

Everything is kept in one file, `.env`. `.env.example` lists every setting of the 26. The quickest way to make one is
from keys you already have:

```bash
source .venv/bin/activate
python -m tools.make_env --from ~/another-project/.env      # more than one --from is fine
```

It knows 26 providers by the names their keys usually have (`python/agent/providers.toml`), asks each one a tiny
question and switches on the models that answered. A provider that refused stays in the file with the reason. Model
servers on this computer are found without a key. No key is printed, and only its own provider gets it. Running it again
keeps what you changed.

| Setting | Meaning |
|---|---|
| `GROQ_API_KEY` | The key. Every provider has one, under its own name |
| `GROQ_MODELS` | The models on offer, with commas between them: `openai/gpt-oss-120b as gpt-oss-120b, ...` |
| `CUSTOM_URL`, `CUSTOM_API_KEY`, `CUSTOM_MODELS` | Any other server with an OpenAI-compatible `/chat/completions` address that supports streaming and tools |
| `AGENT_HARNESS`, `AGENT_MODEL` | What new conversations start with |
| `CODEX_PATH`, `CLINE_PATH`, `ANTIGRAVITY_PATH` | Where a harness is, when it is not on the `PATH` |
| `AGENT_CHECK_MODELS` | What the monthly check compares. Empty: only the models on this computer, which cost nothing |

A saved key is never shown again, and it has to be typed again when the address it is sent to changes. A change counts
at once. Only OpenCode has to be restarted to see another list of models: **Crash the harness** does it.

Only the gateway has the keys, so they never enter the sandbox or a workflow's history. `.env` is not committed. The
contexts do enter the history, as plain text; the encryption from question 13 would cover them. A model that does not
run on this computer is sent the whole context.

Temporal stores at most 2 MB in one value and 50 MB in one workflow's history, by default
([limits](https://docs.temporal.io/self-hosted-guide/defaults)). A context only grows, so a long conversation with a
model that reads a large context can pass the first: a turn whose record would be larger than 2 MB ends with that
reason, and is not retried (`python/agent/activities.py`, `fits`). From inside, each turn of a post stores its whole
context, so a post of many long turns comes nearer the history's limit than one from outside.
