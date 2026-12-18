/*
 * The training run of `python/training/workflows.py`, written again with Temporal's Java SDK.
 *
 * Only the workflow is here: what the run holds, when it goes back, and what it answers a person. The steps that
 * train stay where the model is. They are the Python activities of `python/training/activities.py`, and this workflow
 * calls them by their names, on the task queue of the Python workers:
 *
 *     this workflow (Java, queue training-java)         the steps (Python)
 *     ---------------------------------------------     ------------------
 *     plan_training     ->  queue of the trainers   ->  fixes the version and the rows of every step
 *     train_steps       ->  queue of the trainers   ->  trains to the next checkpoint, or stops at a bad section
 *     measure           ->  queue of the trainers   ->  the loss on the rows held back
 *     compare_versions  ->  queue training          ->  which rows differ between two versions of the table
 *
 * The workflow in Python is the one to read first. This one makes the same decisions in the same order, so that a
 * run of either ends on the same adapter.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package training;

import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.Async;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.CompletablePromise;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowLock;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import training.Shapes.Difference;
import training.Shapes.Plan;
import training.Shapes.RollBack;
import training.Shapes.Section;
import training.Shapes.Segment;
import training.Shapes.Trained;
import training.Shapes.TrainingRequest;
import training.Shapes.TrainingResult;
import training.Shapes.Usual;

/** One training run. Temporal makes an object of this class for every run, and its fields are what the run holds. */
public final class TrainingWorkflowImpl implements TrainingWorkflow {
  /** The largest part of the data a run may leave out by itself. Past it the run asks a person. */
  private static final double MOST_LEFT_OUT = 0.25;

  /** Over how many checkpoints the usual loss is averaged. */
  private static final int POOLED = 3;

  /** What a person may answer when the run asks. */
  private static final List<String> CHOICES = Collections.unmodifiableList(Arrays.asList("go on", "stop"));

  /** How long the run waits for that person. */
  private static final Duration ANSWER_WITHIN = Duration.ofDays(1);

  /** What a run that stops is called in its failure, for a caller that tells failures apart. */
  private static final String STOPPED = "TrainingStopped";

  private TrainingRequest request;
  private String pythonQueue;
  private String trainers;
  private Plan plan;
  private int kept;
  private final TreeMap<Integer, String> checkpoints = new TreeMap<>();
  private final TreeMap<Integer, Usual> usual = new TreeMap<>();
  private int version;
  private final TreeSet<Integer> rows = new TreeSet<>();
  private final TreeSet<Integer> leftOut = new TreeSet<>();
  private final TreeSet<Integer> absent = new TreeSet<>();
  private final List<RollBack> rollbacks = new ArrayList<>();
  private int changes;
  private final WorkflowLock moving = Workflow.newWorkflowLock();
  private int moves;
  private Map<String, Object> question;
  private String choice;

  @Override
  public TrainingResult run(TrainingRequest request, String pythonQueue) {
    this.request = request;
    this.pythonQueue = pythonQueue == null ? "training" : pythonQueue;
    this.trainers = request.stepsQueue == null ? this.pythonQueue : request.stepsQueue;
    for (Section section : request.leaveOut) {
      leftOut.addAll(rowsOf(section));
    }
    plan = python(trainers, 60, "Plan the steps").planTraining(request);
    checkpoints.put(0, plan.start);
    usual.put(0, plan.usual);
    version = plan.version;
    for (List<Integer> step : plan.steps) {
      rows.addAll(step);
    }
    while (true) {
      while (kept < plan.steps.size()) {
        trainSegment();
      }
      int seen = changes;
      Steps steps = python(trainers, 60, "Measure with the rows held back");
      double loss = steps.measure(request, checkpoints.get(kept));
      // A person who named rows or a version while the adapter was measured takes the run back: it is not finished
      // yet. One who is being answered right now is waited for.
      Workflow.await(Workflow::isEveryHandlerFinished);
      if (seen == changes) {
        TrainingResult result = new TrainingResult();
        result.checkpoint = checkpoints.get(kept);
        result.version = version;
        result.steps = kept;
        result.loss = loss;
        result.leftOut = new ArrayList<>(leftOut);
        result.rollbacks = rollbacks;
        return result;
      }
    }
  }

  @Override
  public String takeOut(Section section) {
    RollBack change = leaveOut(rowsOf(section), "a person named them", null);
    String named = "rows " + section.first + " to " + (section.first + section.count - 1);
    if (change.backTo == change.atStep) {
      return named + " are left out from here on; no step that is kept had trained on them";
    }
    String back = "from step " + change.atStep + " to the checkpoint after step " + change.backTo;
    return named + " are left out; the run goes back " + back;
  }

  @Override
  public void mayTakeOut(Section section) {
    if (plan == null) {
      throw new IllegalStateException("the run has not planned its steps yet");
    }
    List<Integer> named = rowsOf(section);
    if (section.count < 1 || !rows.containsAll(named)) {
      throw new IllegalArgumentException("the data has rows " + rows.first() + " to " + rows.last());
    }
    if (leftOut.containsAll(named)) {
      throw new IllegalArgumentException("those rows are left out already");
    }
  }

  @Override
  public String useVersion(int newer) {
    // One move at a time: the next one compares with the version this one ends on.
    moves += 1;
    moving.lock();
    try {
      return move(newer);
    } finally {
      moving.unlock();
      moves -= 1;
    }
  }

  @Override
  public void mayUseVersion(int newer) {
    if (plan == null) {
      throw new IllegalStateException("the run has not planned its steps yet");
    }
    if (newer == version && moves == 0) {
      throw new IllegalArgumentException("the run reads version " + newer + " already");
    }
  }

  @Override
  public String decide(String answer) {
    choice = answer;
    return "recorded: " + answer;
  }

  @Override
  public void mayDecide(String answer) {
    if (question == null) {
      throw new IllegalStateException("nothing is waiting for a decision");
    }
    if (!CHOICES.contains(answer)) {
      throw new IllegalArgumentException("'" + answer + "' is not one of " + String.join(", ", CHOICES));
    }
  }

  @Override
  public Map<String, Object> progress() {
    Map<String, Object> now = new LinkedHashMap<>();
    now.put("step", kept);
    now.put("steps", plan == null ? 0 : plan.steps.size());
    now.put("checkpoint", checkpoints.get(kept));
    now.put("version", version);
    now.put("left_out", new ArrayList<>(leftOut));
    now.put("rollbacks", rollbacks.size());
    return now;
  }

  @Override
  public Map<String, Object> record() {
    List<List<Object>> saved = new ArrayList<>();
    for (Map.Entry<Integer, String> checkpoint : checkpoints.entrySet()) {
      saved.add(Arrays.<Object>asList(checkpoint.getKey(), checkpoint.getValue()));
    }
    Map<String, Object> held = progress();
    held.put("table", request.table);
    held.put("checkpoints", saved);
    held.put("went_back", rollbacks);
    return held;
  }

  @Override
  public String stage() {
    if (plan == null) {
      return "planning the steps";
    }
    String out = leftOut.isEmpty() ? "" : "; " + leftOut.size() + " rows left out";
    return "step " + kept + " of " + plan.steps.size() + ", on version " + version + " of the data" + out;
  }

  @Override
  public Map<String, Object> awaiting() {
    return question;
  }

  /** Train the steps up to the next checkpoint once: keep them, or leave out the bad section they ran into. */
  private void trainSegment() {
    int first = kept;
    int seen = changes;
    int last = Math.min(first + request.stepsPerCheckpoint, plan.steps.size());
    TreeSet<Integer> skipped = new TreeSet<>(leftOut);
    skipped.addAll(absent);
    Segment segment = new Segment();
    segment.request = request;
    segment.version = version;
    segment.checkpoint = checkpoints.get(first);
    segment.first = first + 1;
    segment.steps = new ArrayList<>();
    for (List<Integer> step : plan.steps.subList(first, last)) {
      List<Integer> trainedOn = new ArrayList<>(step);
      trainedOn.removeAll(skipped);
      segment.steps.add(trainedOn);
    }
    segment.usual = usualAt(first);
    segment.leftOut = new ArrayList<>(skipped);
    double seconds = request.stepSeconds * segment.steps.size() + 30;
    Steps steps = python(trainers, seconds, "Loop: train steps " + (first + 1) + " to " + last);
    CompletablePromise<Trained> training = Workflow.newPromise();
    CancellationScope scope =
        Workflow.newCancellationScope(() -> training.completeFrom(Async.function(steps::trainSteps, segment)));
    scope.run();
    Workflow.await(() -> training.isCompleted() || changes != seen);
    if (changes != seen) {
      // Rows were named, or the data moved, while the segment trained. It is built on what was: stop it.
      scope.cancel();
      return;
    }
    Trained trained = training.get();
    if (trained.checkpoint != null) {
      kept = last;
      checkpoints.put(last, trained.checkpoint);
      usual.put(last, trained.usual == null ? usual.get(first) : trained.usual);
      return;
    }

    // A step ran into rows that are far off. It did not learn from them, and nothing of the segment was saved,
    // so the run is already back at its checkpoint.
    String size = trained.spikeLoss == null ? "is not a number" : "is " + threeDigits(trained.spikeLoss);
    String found = "the loss of a row " + size + " at step " + trained.spikeStep;
    if (trained.bad.isEmpty()) {
      throw ApplicationFailure.newNonRetryableFailure(found + ", and no row explains it; " + lastGood(), STOPPED);
    }
    Set<Integer> without = new HashSet<>(leftOut);
    without.addAll(trained.bad);
    if (without.size() > MOST_LEFT_OUT * rows.size()) {
      String most = Math.round(MOST_LEFT_OUT * 100) + "%";
      askToGoOn(
          Character.toUpperCase(found.charAt(0)) + found.substring(1)
              + ". Leaving out the section it belongs to would leave out more than " + most + " of the data. Go on?");
      if (changes != seen) {
        return;
      }
    }
    leaveOut(trained.bad, found, trained.spikeStep - 1);
  }

  /** Take back every kept step that was built on one of these rows, and stop the segment that is training. */
  private void goBack(Collection<Integer> bad) {
    for (int used = 0; used < kept; used++) {
      if (!Collections.disjoint(plan.steps.get(used), bad)) {
        // `used` steps came before the first one that had such a row: go back to a checkpoint of those.
        kept = checkpoints.floorKey(used);
        checkpoints.tailMap(kept, false).clear();
        usual.tailMap(kept, false).clear();
        break;
      }
    }
    changes += 1;
  }

  /** Leave rows out from here on, and take back every step that was built on one of them. */
  private RollBack leaveOut(Collection<Integer> bad, String why, Integer reached) {
    TreeSet<Integer> fresh = new TreeSet<>(bad);
    fresh.removeAll(leftOut);
    RollBack change = new RollBack();
    change.why = why;
    change.rows = new ArrayList<>(fresh);
    change.atStep = reached == null ? kept : reached;
    goBack(fresh);
    leftOut.addAll(fresh);
    change.backTo = kept;
    rollbacks.add(change);
    return change;
  }

  /** Go on with another version of the table, and take back every step built on a row that differs. */
  private String move(int newer) {
    int older = version;
    String label = "Branch: compare version " + older + " of the data with version " + newer;
    Difference found = python(pythonQueue, 5, label).compareVersions(request.table, older, newer);
    TreeSet<Integer> different = new TreeSet<>(found.changed);
    different.addAll(found.removed);
    different.addAll(found.added);
    different.retainAll(rows);
    RollBack change = new RollBack();
    change.why = "the data moved from version " + older + " to version " + newer;
    change.rows = new ArrayList<>(different);
    change.atStep = kept;
    goBack(different);
    // A row that was left out and is different now is a new row: it is trained on again, and judged again.
    leftOut.removeAll(found.changed);
    leftOut.removeAll(found.added);
    absent.addAll(found.removed);
    absent.removeAll(found.added);
    absent.retainAll(rows);
    version = newer;
    change.backTo = kept;
    rollbacks.add(change);
    String counts = found.changed.size() + " changed, " + found.removed.size() + " removed, " + found.added.size();
    String moved = "version " + newer + ": " + counts + " added; ";
    if (change.backTo == change.atStep) {
      return moved + "no step that is kept had trained on a row that differs";
    }
    return moved + "the run goes back from step " + change.atStep + " to the checkpoint after step " + kept;
  }

  /** Wait for a person when the run cannot decide by itself; stop the run when they say so, or after a day. */
  private void askToGoOn(String text) {
    Map<String, Object> asked = new LinkedHashMap<>();
    asked.put("question", text);
    asked.put("options", CHOICES);
    asked.put("timeout_seconds", ANSWER_WITHIN.getSeconds());
    question = asked;
    choice = null;
    boolean answered = Workflow.await(ANSWER_WITHIN, () -> choice != null);
    question = null;
    if (!answered || "stop".equals(choice)) {
      String why = "stopped by a person, or nobody answered; " + lastGood();
      throw ApplicationFailure.newNonRetryableFailure(why, STOPPED);
    }
  }

  /** Name the checkpoint a stopped run leaves behind, for whoever starts again from it. */
  private String lastGood() {
    return "the last good checkpoint is " + checkpoints.get(kept) + ", after step " + kept;
  }

  /** Say what the loss of a row usually is at a checkpoint: the average over the last few checkpoints up to it. */
  private Usual usualAt(int step) {
    List<Usual> known = new ArrayList<>(usual.headMap(step, true).values());
    List<Usual> recent = known.subList(Math.max(0, known.size() - POOLED), known.size());
    double[] losses = new double[recent.size()];
    double[] spreads = new double[recent.size()];
    for (int index = 0; index < recent.size(); index++) {
      losses[index] = recent.get(index).loss;
      spreads[index] = recent.get(index).spread;
    }
    return new Usual(total(losses) / recent.size(), total(spreads) / recent.size());
  }

  /**
   * Make a step that a Python worker carries out, with the timeouts and retries of `python/blocks/policy.py`.
   *
   * @param queue The task queue of the Python workers that have the step.
   * @param seconds How long one attempt is expected to take.
   * @param summary The step's label in the history.
   * @return The steps, to call one of.
   */
  private Steps python(String queue, double seconds, String summary) {
    RetryOptions retries =
        RetryOptions.newBuilder()
            .setInitialInterval(Duration.ofSeconds(1))
            .setBackoffCoefficient(2)
            .setMaximumInterval(Duration.ofSeconds(10))
            .build();
    ActivityOptions options =
        ActivityOptions.newBuilder()
            .setTaskQueue(queue)
            .setStartToCloseTimeout(seconds(seconds + 10))
            // A step of a large model may be silent for the time of several steps.
            .setHeartbeatTimeout(seconds(Math.max(3, 5 * request.stepSeconds)))
            .setRetryOptions(retries)
            .setSummary(summary)
            .build();
    return Workflow.newActivityStub(Steps.class, options);
  }

  /** Turn seconds, with their fraction, into a length of time. */
  private static Duration seconds(double seconds) {
    return Duration.ofMillis(Math.round(seconds * 1000));
  }

  /** List the numbers of a section's rows. */
  private static List<Integer> rowsOf(Section section) {
    List<Integer> numbers = new ArrayList<>();
    for (int row = section.first; row < section.first + section.count; row++) {
      numbers.add(row);
    }
    return numbers;
  }

  /**
   * Add numbers as Python's `sum` adds them, so that an average comes out the same in both languages to the last bit.
   *
   * <p>Since Python 3.12 `sum` keeps what each addition rounds away and adds it at the end. A plain loop does not,
   * and for about one list of three numbers in five its last bit is another.
   *
   * @param numbers The numbers.
   * @return Their sum.
   */
  static double total(double[] numbers) {
    double sum = 0;
    double lost = 0;
    for (double one : numbers) {
      double next = sum + one;
      lost += Math.abs(sum) >= Math.abs(one) ? sum - next + one : one - next + sum;
      sum = next;
    }
    return lost != 0 && !Double.isNaN(lost) && !Double.isInfinite(lost) ? sum + lost : sum;
  }

  /**
   * Write a number with three digits that count, as Python's `:.3g` writes it: 40.5, 5.89, 1.23e+03.
   *
   * @param value The number.
   * @return Its text.
   */
  static String threeDigits(double value) {
    if (Double.isNaN(value) || Double.isInfinite(value)) {
      return Double.isNaN(value) ? "nan" : value > 0 ? "inf" : "-inf";
    }
    if (value == 0) {
      return "0";
    }
    BigDecimal rounded = new BigDecimal(value).round(new MathContext(3, RoundingMode.HALF_EVEN));
    int exponent = rounded.precision() - rounded.scale() - 1;
    if (exponent >= -4 && exponent < 3) {
      return rounded.stripTrailingZeros().toPlainString();
    }
    String digits = rounded.movePointLeft(exponent).stripTrailingZeros().toPlainString();
    return digits + (exponent < 0 ? "e-" : "e+") + (Math.abs(exponent) < 10 ? "0" : "") + Math.abs(exponent);
  }
}
