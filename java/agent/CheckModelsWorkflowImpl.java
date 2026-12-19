/*
 * Check whether another model would do the agent's work as well and faster, and make it the default.
 * `CheckModelsWorkflow` of `agent/tune.py` in Java.
 *
 * The check takes the newest turns of the default model, gives their inputs to the other models, and follows the rule
 * in `Analysis.choose`. Of several better models the fastest wins.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Compare.Comparison;
import agent.Compare.Report;
import agent.Rerun.DefaultChoice;
import agent.Rerun.TurnFacts;
import agent.Tune.CheckReport;
import agent.Tune.CheckRequest;
import blocks.Cancel;
import blocks.Policy;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ChildWorkflowFailure;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Workflow;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/** One check. Temporal makes an object of this class for every run. */
public final class CheckModelsWorkflowImpl implements CheckModelsWorkflow {
  /** How long looking for the newest turns may take, in seconds. */
  public static final int SEARCH_SECONDS = 120;

  /** Make the workflow. The worker makes one for each run it carries out. */
  public CheckModelsWorkflowImpl() {}

  @Override
  public CheckReport run(CheckRequest request) {
    try {
      return checked(request);
    } catch (ActivityFailure error) {
      if (Cancel.isCancel(error)) {
        throw Cancel.cancelled(error); // cancelled in a step of the check's own
      }
      throw error;
    }
  }

  /** Compare the other models with the default one, and make the best of the better ones the default. */
  private static CheckReport checked(CheckRequest request) {
    CheckReport report = new CheckReport();
    report.model = Policy.steps(Rerun.class, 5, null).currentDefault();
    Map<String, String> allowed = Policy.steps(Rerun.class, 5, null).modelsToCheck();
    if (!allowed.containsKey(report.model)) {
      report.why.add("The default model is not one the check may use; AGENT_CHECK_MODELS in .env can name it.");
      return report;
    }
    Rerun search = Policy.steps(Rerun.class, SEARCH_SECONDS, "Find the newest turns");
    List<TurnFacts> turns = search.latestTurns(report.model, request.mostTurns);
    report.turns = turns.size();
    if (turns.isEmpty()) {
      report.why.add("The default model has no recorded turn to compare the others on.");
      return report;
    }
    DefaultChoice best = null;
    double fastest = 0;
    for (String model : allowed.keySet()) {
      if (model.equals(report.model)) {
        continue;
      }
      Report found;
      try {
        found = compared(model, turns, request.times, report.why.size() + 1);
      } catch (ChildWorkflowFailure error) {
        if (Cancel.isCancel(error)) {
          // Python's check goes on after a cancel that ended one comparison. Here the check would be closed as
          // cancelled whatever it returned (see `CompareWorkflowImpl`), so it ends at once.
          throw Cancel.cancelled(error);
        }
        report.why.add(model + " could not be compared: " + Compare.reason(error));
        continue;
      }
      report.why.add(found.why);
      // Of several better models the fastest wins, and of two that are as fast the one that was compared first.
      if (found.replace && (best == null || found.summaries.get(1).seconds < fastest)) {
        best = new DefaultChoice(model, found.why);
        fastest = found.summaries.get(1).seconds;
      }
    }
    if (best != null) {
      Policy.steps(Rerun.class, 5, "Make " + best.model + " the default").setDefault(best);
      report.model = best.model;
      report.changed = true;
    }
    return report;
  }

  /** Compare one model with the default, in a workflow of its own that can be opened. */
  private static Report compared(String model, List<TurnFacts> turns, int times, int place) {
    Comparison comparison = new Comparison();
    comparison.model = model;
    comparison.turns = turns;
    comparison.times = times;
    ChildWorkflowOptions.Builder options =
        ChildWorkflowOptions.newBuilder().setWorkflowId(Workflow.getInfo().getWorkflowId() + "-" + place);
    // A child has a memo of its own: tell it too where this run's steps are asked for (`blocks.Policy`).
    String elsewhere = Policy.stepsQueue();
    if (elsewhere != null) {
      options.setMemo(Collections.<String, Object>singletonMap(Policy.STEPS_QUEUE, elsewhere));
    }
    return Workflow.newChildWorkflowStub(CompareWorkflow.class, options.build()).run(comparison);
  }
}
