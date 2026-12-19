/*
 * Give recorded inputs to other models, step by step, and report how their choices and their times compare.
 * `CompareWorkflow` of `agent/compare.py` in Java.
 *
 * The tries run one after another, because two at once would slow each other down and the times would mean nothing.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Analysis.Choice;
import agent.Analysis.Try;
import agent.Compare.Comparison;
import agent.Compare.Report;
import agent.Compare.TurnTries;
import agent.Rerun.JudgeRequest;
import agent.Rerun.TryRequest;
import agent.Rerun.TurnFacts;
import agent.Rerun.Verdict;
import blocks.Cancel;
import blocks.Policy;
import io.temporal.failure.ActivityFailure;
import io.temporal.workflow.Workflow;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/** One comparison. Temporal makes an object of this class for every run, and its fields are what the run holds. */
public final class CompareWorkflowImpl implements CompareWorkflow {
  /** How long the judge may take over one pair, in seconds. */
  public static final int JUDGE_SECONDS = 30;

  private final Report report = new Report();
  private Map<String, String> names = new LinkedHashMap<>();

  /** Make the workflow. The worker makes one for each run it carries out. */
  public CompareWorkflowImpl() {}

  @Override
  public Report run(Comparison comparison) {
    try {
      return compared(comparison);
    } catch (ActivityFailure error) {
      if (Cancel.isCancel(error)) {
        throw Cancel.cancelled(error); // cancelled in a step that the comparison cannot do without
      }
      throw error;
    }
  }

  /** Give every turn's input to both models, and decide by the numbers. */
  private Report compared(Comparison comparison) {
    report.other = comparison.model;
    names = Policy.steps(Rerun.class, 5, null).offeredModels();
    List<TurnFacts> facts = comparison.turns;
    if (facts == null || facts.isEmpty()) {
      Rerun steps = Policy.steps(Rerun.class, 30, "Find the recorded turns");
      facts = steps.recordedTurns(comparison.workflowId, comparison.number);
    }
    if (facts.isEmpty()) {
      report.why = "Nothing is recorded that could be run again.";
      return report;
    }
    report.current = facts.get(0).model;
    LinkedHashSet<String> once = new LinkedHashSet<>();
    once.add(report.current);
    once.add(report.other);
    List<String> contestants = new ArrayList<>(once);
    for (TurnFacts turn : facts) {
      report.turns.add(new TurnTries(turn));
    }
    report.total = facts.size() * contestants.size() * comparison.times;
    for (String model : contestants) {
      limited(Rerun.LONGEST_ANSWER, "Wake up " + name(model)).warmUp(model);
    }
    for (TurnTries entry : report.turns) {
      for (int time = 0; time < comparison.times; time++) {
        for (String model : contestants) {
          entry.tries.add(tried(entry.turn, model));
          report.done++;
          sumUp(contestants);
        }
      }
    }
    return report;
  }

  /**
   * Let one model take one turn, and find out whether it is the recorded step.
   *
   * @param turn The turn.
   * @param model The model's id.
   * @return The model's choice. A model that could not answer is a result too.
   */
  private Try tried(TurnFacts turn, String model) {
    String label = "Turn " + turn.ref.turn + " of " + turn.ref.workflowId + " on " + name(model);
    Try result;
    try {
      result = limited(Rerun.LONGEST_ANSWER, label).tryTurn(new TryRequest(turn.ref, model));
    } catch (ActivityFailure error) {
      stopIfCancelled(error);
      Try failed = new Try(model);
      failed.same = "no";
      failed.why = "It did not answer.";
      failed.error = Compare.reason(error);
      return failed;
    }
    if (result.same.isEmpty()) {
      try {
        Verdict verdict = limited(JUDGE_SECONDS, "Is that the same?").judge(new JudgeRequest(turn.ref, result.full));
        result.same = verdict.same ? "yes" : "no";
        result.why = verdict.why;
      } catch (ActivityFailure error) {
        stopIfCancelled(error);
        result.same = "no";
        result.why = "Nobody could judge it, so it counts as different.";
      }
    }
    return result;
  }

  /**
   * Bring the sums and the decision up to date.
   *
   * @param contestants The models, the current one first.
   */
  private void sumUp(List<String> contestants) {
    List<Try> tries = new ArrayList<>();
    for (TurnTries entry : report.turns) {
      tries.addAll(entry.tries);
    }
    report.summaries = new ArrayList<>();
    for (String model : contestants) {
      report.summaries.add(Analysis.summarise(model, tries));
    }
    if (contestants.size() == 2) {
      Choice decision = Analysis.choose(report.summaries.get(0), report.summaries.get(1), names);
      report.replace = decision.replace;
      report.why = decision.why;
    } else {
      report.why = name(contestants.get(0)) + " against itself: how often it takes the same step again.";
    }
  }

  /**
   * End the comparison when what looks like a try's failure is the comparison's own cancel.
   *
   * <p>Python's workflow hears of a cancel once, in the step it is waiting for: there the try counts as one that did
   * not answer, and the comparison goes on and returns its report. In Java that cannot be had. A workflow that was
   * asked to cancel is closed as cancelled whatever it returns, and its report is dropped. So it ends at once, and
   * no model is asked anything for a report that nobody gets.
   *
   * @param error What a try or the judge failed with.
   */
  private static void stopIfCancelled(ActivityFailure error) {
    if (Cancel.isCancel(error)) {
      throw Cancel.cancelled(error);
    }
  }

  /** Make the steps for one that the comparison can do without: its failure is a result. */
  private static Rerun limited(double seconds, String label) {
    return Workflow.newActivityStub(Rerun.class, Policy.limitedOptions(seconds, Compare.TRIES, label).build());
  }

  /** Find what people call a model. */
  private String name(String model) {
    return names.getOrDefault(model, model);
  }

  @Override
  public Report report() {
    return report;
  }
}
