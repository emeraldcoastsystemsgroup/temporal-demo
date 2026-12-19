# An agent's data, by handle

[Back to the front page](../README.md)

Two agents, `a` and `b`, each with keys of its own. An agent's data is readable only by that agent's worker, and a
workflow's state and history carry only handles to it: never the data, encrypted or not. The feature is small, in
Python (`python/handles/`) and in Java (`java/handles/`), and its tests prove each of these points.

## What it does

**One keyring for each agent** (`python/handles/keys.py`, `java/handles/Keys.java`). Agent `a` reads `HANDLES_KEY_A`
(its active key, in base64), `HANDLES_KEY_A_ID` (the name of the active key's epoch, for example `epoch-2`) and
`HANDLES_KEY_A_RETIRED` (`epoch-1=base64,...`), the way the encryption codec reads its keyring
(`python/blocks/codec.py`); agent `b` reads `HANDLES_KEY_B` and the rest. Without the variables, the demo makes a key
file for each agent on first use, `python/handles/state/keys/<agent>.key`, under the name `epoch-1`. A worker loads
the keyring of its own agent, and of no other.

**The sealed store** (`python/handles/sealed.py`, `java/handles/Sealed.java`). `put` seals a value with the agent's
active key: AES-256-GCM, a fresh nonce, and the handle's agent and epoch bound in as associated data, so a sealed value
cannot be passed off as another agent's or another epoch's. The sealed bytes are kept with the agent's own
content-addressed store (`python/agent/blobs.py`), in `python/handles/state/blobs/<agent>/`. The handle is a
`BlobRef`: the SHA-256 of the sealed bytes, the key epoch (2 for `epoch-2`), and the agent. Its name is that of the
sealed bytes, not of the plaintext, so a handle says nothing about what it holds. `get` opens a value with the key of
its handle's epoch, and refuses with a failure of the type `NoKey`, which is not retried, when the worker holds no
key for that agent or that epoch.

**The workflow** (`python/handles/workflow.py`, `java/handles/HandleWorkflowImpl.java`). `HandleWorkflow` takes a
handle and returns a handle. It asks for one activity, `work`, on the task queue of the handle's agent: `handles-a`,
`handles-b`, and `handles-a-java`, `handles-b-java` for Java. The activity (`python/handles/activities.py`) opens the
handle, counts the words of the text, seals its short report under the same agent, and returns the new handle. The
workflow never sees plaintext.

```bash
python -m handles.worker --agent a               # agent a's worker: a's keyring, the queue handles-a
python -m handles.start --agent a "some text"    # seal the text, start the workflow with its handle, open the result
./bin/java handles.Worker --agent a              # the same in Java, on handles-a-java
./bin/java handles.Start --agent a "some text"
```

The starter is the caller that holds the agent's key: it seals the input on its own side, starts the run with the
handle, and opens the result. It prints `started handles-a-<12 characters of the handle>` and then the report, for
example `2 words, the longest: some`.

## Rotating an agent's keys

Give the agent a new active key, and keep the old one as retired:

```bash
HANDLES_KEY_A=<new key> HANDLES_KEY_A_ID=epoch-2 HANDLES_KEY_A_RETIRED=epoch-1=<old key> \
  python -m handles.worker --agent a
```

New results are sealed under `epoch-2`; a handle of `epoch-1` still opens. Once every value of `epoch-1` has been
sealed again or is no longer needed, leave `epoch-1` out of `HANDLES_KEY_A_RETIRED`: its handles no longer open. The
histories of runs from before the rotation still replay, with no key at all, because a replay runs no activity and so
opens no handle.

## What it does not do

- **There is no workload identity.** Nothing proves that a process is agent `a`'s worker; it is the worker of agent `a`
  because it was started with `--agent a` and given `a`'s keys. In production a workload identity (SPIFFE, or a
  cloud's IAM) would say which worker a process is.
- **There is no key service.** Local key files and environment variables stand in for one. In production a key
  service (KMS) would hand each agent's worker its keys, and only its own, and would rotate them.
- **A task queue is not a wall.** Any process that connects to Temporal may poll `handles-a`. What keeps a wrong worker
  from reading `a`'s data is that it has no key of `a`'s; it can take `a`'s tasks and fail them.
- **The same value sealed twice has two handles**, because each sealing takes a fresh nonce: the store does not keep
  one copy of the same plaintext.
- **Old values are not sealed again** after a rotation: a value of a retired epoch stays as it is until its epoch is
  removed.

## The tests

`tests/test_handles.py` runs the workflow and the activity on the agents' real task queues: the history holds the
handles and no word of the input or of the result; agent `b`'s worker refuses `a`'s handle with `NoKey`, once and
without a retry, and `a`'s worker opens it; after a rotation the old history replays with no key in the environment
or on disk, a new run's result is sealed under `epoch-2`, the old result opens while `epoch-1` is retired, and once
`epoch-1` is removed the old result no longer opens and the history still replays. `tests/test_handles_languages.py`
runs the same in every pairing of the two languages, opens in each language what the other sealed, and replays in Java
a history that a Java worker recorded before the rotation.
