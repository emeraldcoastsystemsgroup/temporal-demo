# A training run that can go back

[Back to the front page](../README.md)

Training an adapter for a model takes hours, and the data is never clean. When a section of it turns out to be bad,
the usual choice is to start again or to carry on with a spoiled adapter, because nobody recorded which step used
which row, or what the state was before it.

`python/training/` trains a LoRA adapter as a workflow. The workflow records what a training script loses: the version
of the data, the rows of every step, the checkpoint after every few steps, and the rows that are left out. Going back is
then a matter of reading. It finds the first step that used a bad row, takes the last checkpoint before it, and trains
on from there. Going forward again is the same loop.

## On the page

![A run that was corrected while it trained, with its table and its own record beside it](training.webp)

http://localhost:8400/training asks four questions and answers each with a run. Its runs are short, so that one can be
watched: 512 rows, read once in the table's order, 8 rows a step, 64 steps and a checkpoint every 8. Where a run had
to go back, a second run is trained that never had the problem, and the run fails if the two adapters differ.

| Question | What is done | What was measured |
|---|---|---|
| **Can a training run find bad data by itself?** | 12 answers, rows 300 to 311, are junk | The run stopped at step 38, the first that met them, and left out those 12 rows and no other. 5 steps were trained again |
| The same, with a section that is a little wrong | 24 answers, rows 296 to 319, belong to the row after | None of them was found. Such answers are fluent text, and at that point cost the adapter little more than right ones |
| **What if the data is corrected in the middle of a run?** | The run leaves the junk rows out. After step 48 the table gets the right answers, as version 1, and the run is told | Back from step 48 to the checkpoint after step 32, and on with the rows it had left out. 85 steps in all. Adapter `30f889e5162f2545`: the one a run makes that reads version 1 from its first step, in 64 steps |
| **What if rows must come out that no loss can see?** | Nothing is wrong with rows 280 to 303, but they have to go. After step 48 a person names them | Back from step 48 to the checkpoint after step 32. 80 steps in all. Adapter `2e6a0df5c90dc69a`: the one a run makes that never read them |
| **What if the machine that trains dies?** | `kill -9` on the worker with the graphics card after step 48 | Ten seconds without a heartbeat, then a second worker trained steps 49 to 56 from their checkpoint. Adapter `30f889e5162f2545`, as a run that nothing happened to |

These are the runs with the language model, on the computer named under [What was measured](#what-was-measured). A
question with its second run takes about two minutes there. The page starts the worker with the graphics card for a
run and stops it afterwards, so the card is free between runs.

The page uses the graphics card only where `.env` names the Python that trains on it, as `TRAINING_PYTHON` (see
[below](#try-it-with-a-graphics-card)). Where it names none, the page trains with the small trainer and says so in
the run's first line: 240 rows, 30 steps, a checkpoint every 5, the section at rows 100 to 111, and about 40 seconds
for a question. The same four answers come out, with other names. It is switched off until a person switches it on
because a model loaded onto a card that other programs fill can push them off it: see [Limits](#limits).

The panel on the right asks the table and the run separately, because they are kept separately: the versions of the
table by Delta Lake, and the checkpoints, the rows left out and each time the run went back by the workflow.

## What the table keeps, and what the run adds

Delta Lake already goes back and forward, for the data. A trainer's checkpoints already start a run again. What
neither has is the link between the two.

| | Delta Lake | Checkpoints | The workflow |
|---|---|---|---|
| Every version of the data stays readable | yes | | |
| Which rows differ between two versions | yes | | |
| The adapter and the optimizer's state after step N | | yes | |
| Which version of the data, and which rows, each checkpoint was built on | | | yes |
| The last checkpoint that never saw a given row | | | yes |
| Who took which rows out, when, and what the run did about it | | | yes |
| Going on after the trainer died, with nobody there | | | yes |

The table can give version 0 back, and cannot say which checkpoint belongs to it. A checkpoint can be loaded, and
does not say which rows it has seen. Putting the two together by hand, days into a run, is the state that is hard to
get back to. The workflow adds that link and nothing else: it trains nothing and stores no data.

It pays for:

* **A long run on data that arrives over time, or is read in order.** Bad data is then met late, and going back
  keeps what was trained before it.
* **Rows that must not be in a model.** The run can say which checkpoints have seen them.
* **A run that several people decide about.** Every decision is in one history, with what the run did about it.

It does not pay for:

* **A run of minutes.** Starting again is cheaper.
* **A fixed set that is shuffled.** Every row is used early in the first round, so going back past a row goes almost
  to the start (see [Limits](#limits)). The run still does the right thing; it saves little.
* **Starting again after a crash, and nothing else.** A job scheduler that starts the script again, and a trainer
  that takes up its newest checkpoint, do that without a workflow.

## What is known practice, and what is added

No part of this is a new idea. Each is in use, and most are done by hand.

| Part | Where it is known from |
|---|---|
| A training job as a workflow that outlives its machines | Temporal names the training of models among its uses for AI ([its documentation](https://docs.temporal.io/ai)) |
| Going back to a checkpoint before the loss jumped, and skipping the data that came next | The makers of PaLM restarted about 100 steps before a jump and skipped 200 to 500 batches ([the PaLM paper](https://arxiv.org/abs/2204.02311)) |
| Taking rows out of a model by training again from the last checkpoint that never saw them | SISA training, in the paper that named machine unlearning ([Bourtoule and others](https://arxiv.org/abs/1912.03817)) |

What the run adds is the record that turns these from a search into a step: which version of the table and which
rows every checkpoint was built on, kept by the run itself, so that the run picks the checkpoint and says what it did.
A short search found no published example of the three together. That is not proof that nobody has built it.

One caution from the same paper: its jumps came from particular batches meeting a particular state of the model, and
the same batches did no harm from an earlier checkpoint. A rule that blames rows, as the one here does, has that limit.

## What is trained

| | The real run | The small run |
|---|---|---|
| Model | Qwen2.5-0.5B-Instruct, 494 million numbers, frozen | A table of 18 numbers, frozen |
| Adapter | A LoRA of rank 8 on the attention of every layer, made with PEFT: 96 tables, 540,672 numbers | A LoRA of rank 2 in plain Python (`python/training/lora.py`) |
| Data | 1,024 instructions and answers from Databricks' `databricks-dolly-15k` | 240 rows of made-up numbers |
| Where the data is | A Delta Lake table | A Delta Lake table |
| Steps | 256: two rounds, 8 rows a step, a checkpoint every 16 | 60: two rounds, 8 rows a step, a checkpoint every 5 |
| Needs | A graphics card, `torch`, `transformers`, `peft` | Nothing but this project |
| Code | `python/training/gpu.py` | `python/training/small.py` |

The small run is there so that the tests run in seconds on any computer. Everything else is shared: the same
workflow, the same steps and the same table drive both, through seven calls (`python/training/trainer.py`).

The Delta Lake table is written and read with the open-source `deltalake` library, in a folder under
`python/training/state/`. It needs no account and no Spark. A table in cloud storage or in Databricks is read the same
way, by its address.

## Try it without a graphics card

```bash
source .venv/bin/activate
python -m training.worker                  # in one terminal; Ctrl-C kills it at once
python -m training.start                   # in another
python -m training.start --spoiled 100     # rows 100 to 111 are far off
python -m training.start --off 40          # rows 40 to 63 are a little off; it prints the command that corrects them
python -m training.start --spoiled 100 --in-order   # the rows in the table's order, as on the page, not shuffled
```

| Run | What you should see |
|---|---|
| `python -m training.start` | `adapter 996b44bcd98ba15f after 60 steps on version 0 of the data; loss on the rows held back: 0.0955` |
| The same, and Ctrl-C on the worker while it runs, then start the worker again | The same adapter, with the same name |
| `--spoiled 100` | `the loss of a row is 40.5 at step 2, 12 rows: from step 1 back to step 0`, and adapter `b44e20fb42e7fe89` |
| `--off 40`, and nothing else | `the loss of a row is 1.29 at step 31, 24 rows: from step 30 back to step 0`: the rows stand out only once the adapter has learned |
| `--off 40`, and the two printed commands while it runs | `the data moved from version 0 to version 1`, and adapter `996b44bcd98ba15f`: the one a run on good data makes |

A checkpoint's name is a hash of what is in it, so two runs that print the same name made the same adapter, to the
last bit. The names above are from one computer; another processor may round differently and print other names.

## Try it with a graphics card

The real trainer needs a Python that has `torch` for your graphics card, `transformers` and `peft`, and this
project's own requirements. Where `torch` is installed for the system already:

```bash
python3 -m venv --system-site-packages .venv-gpu
.venv-gpu/bin/pip install -r requirements.txt transformers peft
```

The first run downloads the model (about 1 GB) and the rows (13 MB) from Hugging Face.

`bin/setup` did not make `.venv-gpu`, so that Python does not know that the packages are in `python/`.
`PYTHONPATH=python` tells it. The page does the same for the worker it starts.

```bash
.venv/bin/python -m training.worker                                # terminal 1: runs the workflow
PYTHONPATH=python .venv-gpu/bin/python -m training.worker --gpu    # terminal 2: loads the model and trains
.venv/bin/python -m training.start --real                          # terminal 3
```

Two workers, because that is how such a run is laid out: the workflow needs almost nothing and runs anywhere, and
the steps that train go to a task queue of their own (`training-gpu`), where only workers with a graphics card
listen. A worker with a graphics card trains one step at a time.

The page uses that trainer once `.env` names its Python, and goes back to the small one when the line is emptied:

```bash
TRAINING_PYTHON=.venv-gpu/bin/python
```

The page reads `.env` again when it changes, so it needs no restart. Look first at what else holds the card
(`nvidia-smi`): the page loads the model for a run without asking whether there is room.

## What was measured

On one computer (NVIDIA GB10; torch 2.14.1 with CUDA 13.0, transformers 5.27.1, peft 0.22.0), on 18 December 2026.
A step takes about half a second, a run of 256 steps between 132 and 192 seconds while another model was being
served from the same card, and the trainer takes 9.7 GB of graphics memory. The loss on 64 rows that are never
trained on falls from 2.10 before training to 1.63.

| Run | What happened | Adapter at the end |
|---|---|---|
| `--real` | 256 steps, nothing left out | `08b2b09153ec4cee`, loss 1.6343 |
| `--real`, and `kill -9` on the worker with the graphics card after step 80; another one started | The segment was silent for ten seconds, was given to the new worker, and trained again from its checkpoint | `08b2b09153ec4cee` |
| `--real --junk 300`: 12 answers are junk | `the loss of a row is 6.48 at step 1, 12 rows`: rows 300 to 311 exactly, before the step learned from them | `3b450932acc56e6a`, loss 1.6348 |
| The same; after step 96 the table was corrected and the run told to use version 1 | `version 1: 12 changed, 0 removed, 0 added; the run goes back from step 96 to the checkpoint after step 0` | `08b2b09153ec4cee`: the adapter of the run on good data |
| `--real`; after step 96 a person took rows 500 to 523 out | `the run goes back from step 96 to the checkpoint after step 0` | `62ca5a42f3ee2d81`, as a run that left them out from the start |
| `--real`; after step 112 a person took rows 810 to 813 out, which step 96 had used first | `the run goes back from step 112 to the checkpoint after step 80` | `ad4a84f69a8d3745`, as a run that left them out from the start |
| `--real --swapped 700`: 24 answers belong to the row after | `the loss of a row is 7.61 at step 6, 11 rows`: rows 700 to 710. The other 13 were not found | `71dbc67af9883a13`, loss 1.6347 |

In every pair the two adapters are the same to the last bit, whenever the change came. That holds because nothing is
left to chance: the adapter's first numbers come from the run's seed, the order of the rows is recorded, a checkpoint
holds the optimizer's state, and the graphics card is told to give the same answer twice (`python/training/gpu.py` says
how). On another card or another version of a library the names differ.

## Where the hooks are

**In the trainer.** `python/training/trainer.py` is the seam: `begin`, `load`, `forward`, `learn`, `save`,
`at_checkpoint` and `held_back`. A trainer never hears of Temporal, and the workflow never sees a weight. To train
something else, write these seven calls for it and choose it in the worker, as `python/training/worker.py` does with
`--gpu`.

**Not by attaching.** Elsewhere this project puts Temporal around software without changing it:
`python/script/attach.py` reads a script and makes each call of one of its functions a step, `python/n8n/attach.cjs` is
loaded into n8n, and `python/agent/opencode/plugins/temporal.ts` is a plugin of the agent's harness. That works where
what a step returns is plain data: a step that is done is not run again, and what was recorded is handed back. A
trainer's state is an adapter on a graphics card. It cannot be handed back from a record; it has to be loaded from a
checkpoint. So the seam here is seven calls and not one line. A callback added to a training script that exists could
record the rows and the checkpoints and stop the run. To go back and forward, the script would still have to start from
a named checkpoint without named rows. That is not built here.

**Between the steps.** `python/training/activities.py` has the loop. Before a step learns from its rows it looks at
their losses, which is where a bad section is stopped (see below).

**From outside, while the run trains.** These reach the workflow as updates, and each answers with what the run does
about it:

```bash
bin/temporal workflow update execute -w <run> --name take_out --input '{"first": 500, "count": 24}'
bin/temporal workflow update execute -w <run> --name use_version --input 1
bin/temporal workflow update execute -w <run> --name decide --input '"go on"'
bin/temporal workflow query -w <run> --type stage
bin/temporal workflow query -w <run> --type record
```

| Update | What it does |
|---|---|
| `take_out` | Leaves a section out from here on, and takes back every step that had trained on one of its rows |
| `use_version` | Goes on with another version of the table. Rows that differ are read as they are now, and every step built on one of them is taken back. A row the run had left out, and that is different now, is trained on again |
| `decide` | Answers the run when it asks: `go on` or `stop` |

A section outside the data, a version that does not exist, and a change that would change nothing are refused, and
nothing is recorded. `stage` answers in a sentence. `record` answers with what the run holds: its table, the
checkpoint after each kept step, the rows left out, and each time it went back.

## What the workflow keeps

| It keeps | Why going back needs it |
|---|---|
| The version of the table | A run reads one version, whatever is written to the table meanwhile, until it is told to use another |
| The rows of every step, drawn once before the first step | A step that is repeated gets the same rows. The order is a recorded fact, not what a random generator draws today |
| The name of the checkpoint after every few steps | The state to go back to. A checkpoint holds the adapter and the optimizer's state, both needed to go on exactly |
| What the loss of a row usually was at each checkpoint | What a bad row is measured against, also after going back |
| The rows that are left out, and why | They are taken out of their steps. Every other row stays in the step it was in |

The workflow keeps names and numbers, never the adapter itself: a checkpoint of the real run is 6.3 MB, far too large
for a workflow's history. The files are in `python/training/state/`, which stands in for the storage that a real run's
workers share.

## How the run finds a bad section

One row with a high loss proves little: every set of data has rows that are hard. Bad data comes in sections, such as
a file that was exported wrongly, so a row is judged together with its neighbours in the table.

1. Before a step learns, each of its rows is compared with what is usual: the median loss of the rows before it, and
   how far they spread. A row more than 2.5 spreads above the median is looked at more closely.
2. Its neighbours in the table are measured against the last checkpoint, without learning, to both sides. The search
   adds up how far each row lies above what is usual, and a side ends where four rows in a row add nothing.
3. If the sum is more than 10 spreads, the rows up to there are a bad section. Otherwise the row was only hard, and
   the step learns from it.
4. A bad section stops the segment before the step learns. Nothing of the segment was saved, so the run is already
   back at its checkpoint. If an earlier step had trained on a row of the section, the run goes back to the
   checkpoint before that step.

Before training, a good row of the real data has a loss around 2.15, and good rows spread about 1.18 around that.
The junk answers have a loss around 6. They are found at the first step that meets one of them.

A run that would leave out more than a quarter of its data asks a person first, and waits at its last checkpoint. A
loss that is not a number, with no row to blame for it, ends the run and names the last good checkpoint.

## The table of data

```bash
python -m training.data history <run>            # the versions of the run's table
python -m training.data correct <run> 300 12     # write the right answers for 12 rows: a new version
python -m training.data remove <run> 300 12      # delete the rows: a new version
```

Every change to a Delta Lake table is a new version, and the old ones stay readable. A run is planned on one version
and keeps to it. `correct` and `remove` stand in for the people who look after the data; they print the `use_version`
command that tells a run about the new version. The run compares the two versions itself, so it needs no list of
what changed.

## Looking at what a run decided, and replaying it

Every decision is an event in the run's history: the plan, each segment and the worker that trained it, each stop
with the rows that were found, each update with what was asked and what the run answered.

* The process monitor draws it: `http://localhost:8400/watch?id=<the run's name>`.
* The Temporal Web UI lists it event by event: `http://localhost:8233/namespaces/default/workflows/<the run's name>`.
* `bin/temporal workflow show -w <run>` prints it.

A history can be replayed against the workflow's code: the code is run again, fed the recorded results, and must
decide the same at every point. The history of the run that was corrected half way, 173 events, replays without a
difference, and the tests replay runs that went back.

Replay answers "would today's code have decided the same?". It does not answer "what if these rows had been left
out?": no step runs during a replay, so nothing is trained. To try another decision, start a run from the same table
and seed with the rows in `leave_out`. The pairs above show that it ends where the first run would have.

## In another language

The workflow and its steps meet only in names and plain data: the name of a step, the task queue it waits on, and
JSON. So the two need not be in one language. The steps stay in Python, where the libraries that train are. The
workflow can be written in any language Temporal has an SDK for: its documentation lists Go, Java, Python,
TypeScript, .NET, PHP and Ruby ([Temporal's SDKs](https://docs.temporal.io/encyclopedia/temporal-sdks)). C++ is not
among them. Code in C++ is reached from a step, as the graphics card's libraries are reached here from a Python step.

The workflow is here three times: in Python (`python/training/workflows.py`), in TypeScript
(`typescript/training/src/workflows.ts`) and in Java (`java/training/TrainingWorkflowImpl.java`). The two others call
the Python steps by their names, and answer the updates and queries of the Python workflow under the same names. A run
is started by the name `TrainingWorkflow` every time. The task queue it is started on decides which language runs it.
The Java is part of the demo's Java, which holds more than this workflow: [One demo, two languages](LANGUAGES.md).

```bash
python -m training.worker                              # terminal 1, in the project's folder: the steps

cd typescript/training && npm install && npm run build
npm run worker                                         # terminal 2: the workflow in TypeScript, on the queue training-ts
python -m training.start --spoiled 100 --typescript    # terminal 3, in the project's folder

./bin/java build                                       # in the project's folder; needs a JDK, 11 or newer
./bin/java training.Worker                             # terminal 2: the workflow in Java, on the queue training-java
python -m training.start --spoiled 100 --java          # terminal 3, in the project's folder
```

The third prints what it prints for the Python workflow: `adapter b44e20fb42e7fe89 after 60 steps`, and 12 rows left
out at step 2. The worker in Java is built for Java 8, as Temporal's SDK is. It was built with JDK 21 and Gradle
8.10, and run on Java 8 and on Java 21.

Measured on 18 December 2026 with the small trainer. Each run in TypeScript and each run in Java was compared with a
run of the Python workflow, and all three ended on the same adapter:

| A run of the workflow in TypeScript, and one in Java | The run of the Python workflow it was compared with | Adapter of all three |
|---|---|---|
| Good data | The same | `996b44bcd98ba15f` |
| 12 rows far off, shuffled | The same. All found them at step 2 | `b44e20fb42e7fe89` |
| 12 rows far off, in the table's order | The same. All found them at step 13 and went back from step 12 to 10 | `b0090dfc46cceadb` |
| A person took 24 rows out after step 20 | One that left them out from its first step | `6e6acda746de5d7a` |
| The table was corrected after step 20 | One that read the corrected version from its first step | `8a3450bb6d95753c` |
| `kill -9` on the worker in that language after step 15, and another one started | The same, with nothing killed | `b44e20fb42e7fe89` |

With the language model on the graphics card, the workflow in TypeScript was run once, with 12 junk answers at rows
300 to 311. It ended on the adapter of the page's run of that question, `ad030da021c11361`, with a loss of 1.6697.
The workflow in Java has not been run with the language model: the card was shared that day (see
[Limits](#limits)).

### As services

Seen as services, a run is two programs and the Temporal Service between them. Neither program calls the other.

| Service | Written in | What it owns | What it needs |
|---|---|---|---|
| The workflow's worker | Python, TypeScript or Java | What the run decides: when to go back, what to leave out, what to ask a person | Little. It holds no model and reads no data |
| The trainer's worker | Python | The model, the checkpoints and the rows | A graphics card for a language model |
| The Temporal Service | Not ours | The history of every run, and the task queues | A database |

* **Neither worker listens on a port.** Each asks the Temporal Service for work on its task queue. So no worker knows
  another's address, and nothing in front of them shares out the load. A step that is asked for while no trainer
  runs waits in its queue.
* **What they agree on is small.** The name of a step, the name of its task queue, and the shapes of
  `python/training/shared.py` as JSON. The trainer's worker was not changed for TypeScript or for Java.
* **One can be replaced while a run is open.** The worker in TypeScript and the worker in Java were each killed with
  `kill -9` after step 15. Another one was started, read the run's history, and the run ended on the adapter of a
  run that nothing happened to. The same holds for the trainer's worker: it is the page's fourth question.
* **The agreement is tested, not assumed.** `tests/test_training_languages.py` runs for each language: the same
  adapter, the same record, the same numbers told to the trainer, and a field that the other language does not know
  handed on to the steps as it came.
* **A step through the Temporal Service takes milliseconds, not microseconds.** Between one step ending and the next
  being asked for, the workflow's worker and the Temporal Service took about 5 ms in Python and about 8 ms in
  TypeScript and in Java. The step then reached a Python worker in 1.5 ms. These are medians of 35 steps, on one
  computer with Temporal's development server; a network and a real database add to them. For a step that trains
  for seconds it is nothing. For a call that takes a millisecond itself it is most of the time, and such a call
  belongs inside a step.
* **What is not shown here.** A change to the workflow while runs are open has to keep their histories readable,
  and that has to be done in every language the workflow is written in.

What a second language costs:

* **The shared pieces are written again.** Asking a person (`python/blocks/human.py`) and the timeouts and retries
  (`python/blocks/policy.py`) are Python. The workflows in TypeScript and in Java have those lines again, and the shapes
  of `python/training/shared.py` as well. In Java a shape is a class, and a field that Python spells `at_step` is named
  twice.
* **Each SDK has its own words.** One change at a time is a lock in Python and in Java, and a chain of promises in
  TypeScript. A segment is stopped by cancelling the step in Python, and by cancelling a scope around it in
  TypeScript and in Java.
* **JSON has one kind of number.** In TypeScript `10.0` leaves Python, arrives as `10`, and goes back as `10`.
  Python's converter takes it for the decimal number its field asks for. In Java the type of the field decides. Had
  a number changed on the way, the adapters would differ.
* **Adding is not the same everywhere.** The workflow tells the trainer what the loss of a row usually is: an average
  over three checkpoints. Since Python 3.12 `sum` keeps what each addition rounds away, and a plain loop does not.
  The first workflow in TypeScript told the trainer `0.9144640136633618` where Python said `0.9144640136633617`. The
  adapters were still the same, because no row lay that close to the line. On 100,000 lists the loop agreed with
  Python for 85,318. Both workflows now add as Python does, and agree for all of them.
* **Nor is writing a number.** Python writes a loss with three digits as `1.23e+03`. JavaScript's own way gives
  `1230`, and it rounds a number that lies exactly between two texts the other way. Of 120,023 numbers it agreed
  with Python for 59,294. Both workflows now round the digits themselves, and agree for all of them.
* **The page starts runs of the Python workflow only.** A run in TypeScript or in Java is started from the command
  line.

## Limits

* **The rule is a rule of thumb.** It found junk exactly. Of 24 answers that belonged to the row after, it found 11
  in a shuffled run and none in the page's run: such answers are fluent text, and many of them cost the model
  little. In ten small runs with a section that is far off, six found it exactly and four took one or two good rows
  at an end with it. No good section was left out in the real runs, or in 40 small runs on good data with different
  seeds. Read in the table's order for two rounds, one of six small runs also left out six good rows in the second
  round.
* **Going back goes as far as the rows were first used.** Shuffled, as the runs from the command line are, a section
  of 24 rows is first used within the first few steps, and the checkpoint before that is the start. Read in the
  table's order, as the page's runs are, the run went back 16 of its 48 steps.
* **Checkpoints are never deleted.** The nine real runs left 475 MB.
* **The rows of every step are in the workflow's history.** That suits thousands of rows. For millions, a run would
  keep the plan in storage and record its address.
* **The same adapter twice has a price.** The real trainer computes attention the plain way, which is slower than
  the usual one and takes more memory.
* **One model, one size.** A larger model changes the times and the memory, not the workflow.
* **The trainer shares the graphics card with whatever else is on it.** The page loads the trainer for a run and
  frees it afterwards. It does not look first whether there is room. On the computer where these were measured the
  memory was nearly full, and two model servers that hold the same card were restarted at moments when a trainer was
  being loaded or was on the card: one of them in every group of runs, the other three times in a day. Both came back
  by themselves. Nine runs that shared one trainer, loaded once, disturbed neither. That is why the page trains with
  the small trainer until `.env` names a Python for the card.

## Tests

`tests/test_training.py` has 38 tests with the small trainer; they need no graphics card and take seven seconds.
`tests/test_training_page.py` has eight for the page: two of its runs, what it shows of a run, and the worker with a
graphics card. `tests/test_training_gpu.py` has five with the real trainer, about a minute and a half. Where there
is no graphics card, or a library, the model or the rows are missing, they are skipped and say which.
`tests/test_training_languages.py` has seven that compare the workflow in another language with the one in Python,
and runs each for TypeScript and for Java. A language needs its runtime and its built worker (`npm install` and
`npm run build` in `typescript/training`; `./bin/java build`), and its tests are skipped without them.

```bash
.venv/bin/pytest tests/test_training.py
.venv-gpu/bin/pip install pytest pytest-asyncio
PYTHONPATH=python .venv-gpu/bin/python -m pytest tests/test_training_gpu.py
```
