/**
 * The training run of `training/workflows.py`, written a second time with Temporal's TypeScript SDK.
 *
 * Only the workflow is here: what the run holds, when it goes back, and what it answers a person. The steps that
 * train stay where the model is. They are the Python activities of `training/activities.py`, and this workflow calls
 * them by their names, on the task queue of the Python workers:
 *
 *     this workflow (TypeScript, queue training-ts)     the steps (Python)
 *     ---------------------------------------------     ------------------
 *     plan_training     ->  queue of the trainers   ->  fixes the version and the rows of every step
 *     train_steps       ->  queue of the trainers   ->  trains to the next checkpoint, or stops at a bad section
 *     measure           ->  queue of the trainers   ->  the loss on the rows held back
 *     compare_versions  ->  queue training          ->  which rows differ between two versions of the table
 *
 * What goes over the line is JSON. A Python dataclass arrives here as an object with the same field names, which is
 * why the fields below are spelled as in `training/shared.py`. The updates and queries have the names of the Python
 * workflow, so a page or a command line cannot tell which of the two runs.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import {
  ApplicationFailure,
  CancellationScope,
  allHandlersFinished,
  condition,
  defineQuery,
  defineUpdate,
  isCancellation,
  proxyActivities,
  setHandler,
} from "@temporalio/workflow";

/** Some rows that follow each other in the data. */
export interface Section {
  first: number;
  count: number;
}

/** What the loss of a row usually is at one point of a run, and how far good rows spread around it. */
interface Usual {
  loss: number;
  spread: number;
}

/** The workflow's input: `TrainingRequest` in `training/shared.py`, which explains each field. */
export interface TrainingRequest {
  run_id: string;
  table: string;
  version: number | null;
  seed: number;
  rows_per_step: number;
  rounds: number;
  steps_per_checkpoint: number;
  spike: number;
  leave_out: Section[];
  step_seconds: number;
  steps_queue: string | null;
  in_order: boolean;
}

/** What is decided once, before the first step: the version, the rows of each step, and the untrained checkpoint. */
interface Plan {
  version: number;
  steps: number[][];
  start: string;
  usual: Usual;
}

/** The steps between two checkpoints, as a trainer is asked to train them. */
interface Segment {
  request: TrainingRequest;
  version: number;
  checkpoint: string;
  first: number;
  steps: number[][];
  usual: Usual;
  left_out: number[];
}

/** What came of a segment: a checkpoint, or the step that ran into a bad section and the rows of that section. */
interface Trained {
  losses: number[];
  usual: Usual | null;
  checkpoint: string | null;
  spike_step: number | null;
  spike_loss: number | null;
  bad: number[];
}

/** What differs between two versions of the table, by the numbers of the rows. */
interface Difference {
  changed: number[];
  removed: number[];
  added: number[];
}

/** One time the run left rows out, or went on with another version of the data. */
interface RollBack {
  why: string;
  rows: number[];
  at_step: number;
  back_to: number;
}

/** The workflow's result. */
export interface TrainingResult {
  checkpoint: string;
  version: number;
  steps: number;
  loss: number;
  left_out: number[];
  rollbacks: RollBack[];
}

/** The Python activities, by the names their functions have in `training/activities.py`. */
interface Steps {
  plan_training(request: TrainingRequest): Promise<Plan>;
  train_steps(segment: Segment): Promise<Trained>;
  measure(request: TrainingRequest, checkpoint: string): Promise<number>;
  compare_versions(table: string, older: number, newer: number): Promise<Difference>;
}

/** The largest part of the data a run may leave out by itself. Past it the run asks a person. */
const MOST_LEFT_OUT = 0.25;

/** Over how many checkpoints the usual loss is averaged. */
const POOLED = 3;

export const takeOut = defineUpdate<string, [Section]>("take_out");
export const useVersion = defineUpdate<string, [number]>("use_version");
export const decide = defineUpdate<string, [string]>("decide");
export const progress = defineQuery<Record<string, unknown>>("progress");
export const record = defineQuery<Record<string, unknown>>("record");
export const stage = defineQuery<string>("stage");
export const awaiting = defineQuery<Record<string, unknown> | null>("awaiting");

/** What a person may answer when the run asks, and how long it waits for them. */
const CHOICES = ["go on", "stop"];
const ANSWER_WITHIN_SECONDS = 24 * 60 * 60;

/**
 * Put numbers in order, each once.
 *
 * @param numbers The numbers.
 * @returns A new list.
 */
function sorted(numbers: Iterable<number>): number[] {
  return [...new Set(numbers)].sort((low, high) => low - high);
}

/**
 * List the numbers of a section's rows.
 *
 * @param section The section.
 * @returns The numbers.
 */
function rowsOf(section: Section): number[] {
  return Array.from({ length: section.count }, (_, index) => section.first + index);
}

/**
 * Add numbers as Python's `sum` adds them, so that an average comes out the same in both languages to the last bit.
 *
 * Since Python 3.12 `sum` keeps what each addition rounds away and adds it at the end. A plain loop does not, and
 * for about one list of three numbers in five its last bit is another.
 *
 * @param numbers The numbers.
 * @returns Their sum.
 */
function total(numbers: number[]): number {
  let sum = 0;
  let lost = 0;
  for (const one of numbers) {
    const next = sum + one;
    lost += Math.abs(sum) >= Math.abs(one) ? sum - next + one : one - next + sum;
    sum = next;
  }
  return lost !== 0 && Number.isFinite(lost) ? sum + lost : sum;
}

/**
 * Make a step that a Python worker carries out, with the timeouts and retries of `blocks/policy.py`.
 *
 * @param queue The task queue of the Python workers that have the step.
 * @param request The run. A step of a large model may be silent for the time of several steps.
 * @param seconds How long one attempt is expected to take.
 * @param summary The step's label in the history.
 * @returns The steps, to call one of.
 */
function python(queue: string, request: TrainingRequest, seconds: number, summary: string): Steps {
  return proxyActivities<Steps>({
    taskQueue: queue,
    startToCloseTimeout: Math.round((seconds + 10) * 1000),
    heartbeatTimeout: Math.round(Math.max(3, 5 * request.step_seconds) * 1000),
    retry: { initialInterval: "1s", backoffCoefficient: 2, maximumInterval: "10s" },
    summary,
  });
}

/**
 * Train in segments with a checkpoint after each; leave bad rows out, and repeat only the steps built on them.
 *
 * @param request The run: its data, its size, and how often it saves a checkpoint.
 * @param pythonQueue The task queue of the Python workers that have the small trainer and compare versions.
 * @returns The finished adapter's checkpoint, how good it is, and what was left out on the way.
 */
export async function TrainingWorkflow(request: TrainingRequest, pythonQueue = "training"): Promise<TrainingResult> {
  const trainers = request.steps_queue ?? pythonQueue;
  let plan: Plan | undefined;
  let kept = 0;
  let checkpoints = new Map<number, string>();
  let usual = new Map<number, Usual>();
  let version = 0;
  let rows = new Set<number>();
  let leftOut = sorted(request.leave_out.flatMap(rowsOf));
  let absent: number[] = [];
  const rollbacks: RollBack[] = [];
  let changes = 0;
  let moving: Promise<unknown> = Promise.resolve();
  let moves = 0;
  let question: Record<string, unknown> | null = null;
  let choice: string | undefined;

  /** Name the checkpoint a stopped run leaves behind, for whoever starts again from it. */
  function lastGood(): string {
    return `the last good checkpoint is ${checkpoints.get(kept)}, after step ${kept}`;
  }

  /** Take back every kept step that was built on one of these rows, and stop the segment that is training. */
  function goBack(bad: number[]): void {
    const those = new Set(bad);
    const used = plan!.steps.slice(0, kept).findIndex((step) => step.some((row) => those.has(row)));
    if (used >= 0) {
      // `used` steps came before the first one that had such a row: go back to a checkpoint of those.
      kept = Math.max(...[...checkpoints.keys()].filter((step) => step <= used));
      checkpoints = new Map([...checkpoints].filter(([step]) => step <= kept));
      usual = new Map([...usual].filter(([step]) => step <= kept));
    }
    changes += 1;
  }

  /** Leave rows out from here on, and take back every step that was built on one of them. */
  function leaveOut(bad: number[], why: string, reached?: number): RollBack {
    const known = new Set(leftOut);
    const fresh = sorted(bad.filter((row) => !known.has(row)));
    const atStep = reached ?? kept;
    goBack(fresh);
    leftOut = sorted([...leftOut, ...fresh]);
    rollbacks.push({ why, rows: fresh, at_step: atStep, back_to: kept });
    return rollbacks[rollbacks.length - 1];
  }

  /** Say what the loss of a row usually is at a checkpoint: the average over the last few checkpoints up to it. */
  function usualAt(step: number): Usual {
    const recent = sorted(usual.keys())
      .filter((at) => at <= step)
      .slice(-POOLED)
      .map((at) => usual.get(at)!);
    return {
      loss: total(recent.map((one) => one.loss)) / recent.length,
      spread: total(recent.map((one) => one.spread)) / recent.length,
    };
  }

  /** Wait for a person when the run cannot decide by itself; stop the run when they say so, or after a day. */
  async function askToGoOn(text: string): Promise<void> {
    question = { question: text, options: CHOICES, timeout_seconds: ANSWER_WITHIN_SECONDS };
    choice = undefined;
    const answered = await condition(() => choice !== undefined, ANSWER_WITHIN_SECONDS * 1000);
    question = null;
    if (!answered || choice === "stop") {
      throw ApplicationFailure.nonRetryable(`stopped by a person, or nobody answered; ${lastGood()}`);
    }
  }

  /** Train the steps up to the next checkpoint once: keep them, or leave out the bad section they ran into. */
  async function trainSegment(): Promise<void> {
    const first = kept;
    const seen = changes;
    const last = Math.min(first + request.steps_per_checkpoint, plan!.steps.length);
    const skipped = new Set([...leftOut, ...absent]);
    const steps = plan!.steps.slice(first, last).map((step) => step.filter((row) => !skipped.has(row)));
    const segment: Segment = {
      request,
      version,
      checkpoint: checkpoints.get(first)!,
      first: first + 1,
      steps,
      usual: usualAt(first),
      left_out: sorted(skipped),
    };
    const seconds = request.step_seconds * steps.length + 30;
    const scope = new CancellationScope();
    let trained: Trained | undefined;
    try {
      await scope.run(async () => {
        // Rows were named, or the data moved, while the segment trains. It is built on what was: stop it.
        void condition(() => changes !== seen).then(
          () => scope.cancel(),
          () => undefined,
        );
        const label = `Loop: train steps ${first + 1} to ${last}`;
        trained = await python(trainers, request, seconds, label).train_steps(segment);
      });
    } catch (error) {
      if (!(isCancellation(error) && changes !== seen)) throw error;
    } finally {
      scope.cancel();
    }
    if (changes !== seen || trained === undefined) return;
    if (trained.checkpoint !== null) {
      kept = last;
      checkpoints.set(last, trained.checkpoint);
      usual.set(last, trained.usual ?? usual.get(first)!);
      return;
    }

    // A step ran into rows that are far off. It did not learn from them, and nothing of the segment was saved,
    // so the run is already back at its checkpoint.
    const size = trained.spike_loss === null ? "is not a number" : `is ${Number(trained.spike_loss.toPrecision(3))}`;
    const found = `the loss of a row ${size} at step ${trained.spike_step}`;
    if (trained.bad.length === 0) {
      throw ApplicationFailure.nonRetryable(`${found}, and no row explains it; ${lastGood()}`);
    }
    if (new Set([...leftOut, ...trained.bad]).size > MOST_LEFT_OUT * rows.size) {
      await askToGoOn(
        `${found[0].toUpperCase()}${found.slice(1)}. Leaving out the section it belongs to would leave out more ` +
          `than ${MOST_LEFT_OUT * 100}% of the data. Go on?`,
      );
      if (changes !== seen) return;
    }
    leaveOut(trained.bad, found, trained.spike_step! - 1);
  }

  /** Go on with another version of the table, and take back every step built on a row that differs. */
  async function move(newer: number): Promise<string> {
    const older = version;
    const label = `Branch: compare version ${older} of the data with version ${newer}`;
    const steps = python(pythonQueue, request, 5, label);
    const { changed, removed, added } = await steps.compare_versions(request.table, older, newer);
    const different = sorted([...changed, ...removed, ...added].filter((row) => rows.has(row)));
    const atStep = kept;
    goBack(different);
    // A row that was left out and is different now is a new row: it is trained on again, and judged again.
    const back = new Set([...changed, ...added]);
    leftOut = leftOut.filter((row) => !back.has(row));
    const here = new Set(added);
    absent = sorted([...absent, ...removed].filter((row) => !here.has(row) && rows.has(row)));
    version = newer;
    const why = `the data moved from version ${older} to version ${newer}`;
    rollbacks.push({ why, rows: different, at_step: atStep, back_to: kept });
    const counts = `${changed.length} changed, ${removed.length} removed, ${added.length} added`;
    if (kept === atStep) {
      return `version ${newer}: ${counts}; no step that is kept had trained on a row that differs`;
    }
    return `version ${newer}: ${counts}; the run goes back from step ${atStep} to the checkpoint after step ${kept}`;
  }

  /** Say how far the run is: the steps kept, the checkpoint after them, and what was left out. */
  function progressNow(): Record<string, unknown> {
    return {
      step: kept,
      steps: plan ? plan.steps.length : 0,
      checkpoint: checkpoints.get(kept) ?? null,
      version,
      left_out: leftOut,
      rollbacks: rollbacks.length,
    };
  }

  setHandler(
    takeOut,
    (section) => {
      const change = leaveOut(rowsOf(section), "a person named them");
      const named = `rows ${section.first} to ${section.first + section.count - 1}`;
      if (change.back_to === change.at_step) {
        return `${named} are left out from here on; no step that is kept had trained on them`;
      }
      const back = `from step ${change.at_step} to the checkpoint after step ${change.back_to}`;
      return `${named} are left out; the run goes back ${back}`;
    },
    {
      // A section that is not in the data, or that changes nothing, is refused: nothing reaches the history.
      validator: (section) => {
        if (plan === undefined) throw new Error("the run has not planned its steps yet");
        const named = rowsOf(section);
        if (section.count < 1 || !named.every((row) => rows.has(row))) {
          throw new Error(`the data has rows ${Math.min(...rows)} to ${Math.max(...rows)}`);
        }
        if (named.every((row) => leftOut.includes(row))) throw new Error("those rows are left out already");
      },
    },
  );
  setHandler(
    useVersion,
    async (newer) => {
      // One move at a time: the next one compares with the version this one ends on.
      moves += 1;
      const mine = moving.then(() => move(newer));
      moving = mine.catch(() => undefined);
      try {
        return await mine;
      } finally {
        moves -= 1;
      }
    },
    {
      validator: (newer) => {
        if (plan === undefined) throw new Error("the run has not planned its steps yet");
        if (newer === version && moves === 0) throw new Error(`the run reads version ${newer} already`);
      },
    },
  );
  setHandler(
    decide,
    (answer) => {
      choice = answer;
      return `recorded: ${answer}`;
    },
    {
      validator: (answer) => {
        if (question === null) throw new Error("nothing is waiting for a decision");
        if (!CHOICES.includes(answer)) throw new Error(`'${answer}' is not one of ${CHOICES.join(", ")}`);
      },
    },
  );
  setHandler(awaiting, () => question);
  setHandler(progress, progressNow);
  setHandler(record, () => ({
    ...progressNow(),
    table: request.table,
    checkpoints: sorted(checkpoints.keys()).map((step) => [step, checkpoints.get(step)]),
    went_back: rollbacks,
  }));
  setHandler(stage, () => {
    if (plan === undefined) return "planning the steps";
    const out = leftOut.length ? `; ${leftOut.length} rows left out` : "";
    return `step ${kept} of ${plan.steps.length}, on version ${version} of the data${out}`;
  });

  plan = await python(trainers, request, 60, "Plan the steps").plan_training(request);
  checkpoints.set(0, plan.start);
  usual.set(0, plan.usual);
  version = plan.version;
  rows = new Set(plan.steps.flat());
  for (;;) {
    while (kept < plan.steps.length) await trainSegment();
    const seen = changes;
    const steps = python(trainers, request, 60, "Measure with the rows held back");
    const loss = await steps.measure(request, checkpoints.get(kept)!);
    // A person who named rows or a version while the adapter was measured takes the run back: it is not finished
    // yet. One who is being answered right now is waited for.
    await condition(allHandlersFinished);
    if (seen === changes) {
      return { checkpoint: checkpoints.get(kept)!, version, steps: kept, loss, left_out: leftOut, rollbacks };
    }
  }
}
