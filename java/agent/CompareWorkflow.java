/*
 * What Temporal and a client know of the workflow that compares two models on recorded turns: its name, and the
 * question it answers while it runs. `CompareWorkflow` of `agent/compare.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Compare.Comparison;
import agent.Compare.Report;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * Try another model on recorded turns, next to the one that took them.
 *
 * <p>Temporal's own replay gives a workflow its recorded results back and never calls a model. That is how a run
 * survives a crash. To compare models the opposite is needed, a new call with the old input, so this is a workflow of
 * its own: the record says what went in, and each try is an activity.
 */
@WorkflowInterface
public interface CompareWorkflow {
  /**
   * Give every turn's input to both models, and decide by the numbers.
   *
   * @param comparison The turns and the other model.
   * @return Every try, the sums and the decision.
   */
  @WorkflowMethod(name = "CompareWorkflow")
  Report run(Comparison comparison);

  /**
   * How far it is, and what it found so far.
   *
   * @return The report as it stands.
   */
  @QueryMethod(name = "report")
  Report report();
}
