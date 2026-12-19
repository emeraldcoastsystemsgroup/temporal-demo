/*
 * What Temporal and a client know of the monthly check of the models: its name. `CheckModelsWorkflow` of
 * `agent/tune.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Tune.CheckReport;
import agent.Tune.CheckRequest;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/** Compare every model with the default on its newest turns, and make the best one the default. */
@WorkflowInterface
public interface CheckModelsWorkflow {
  /**
   * Compare the models one after another. Each comparison is a workflow of its own, so each can be opened.
   *
   * @param request How thorough to be.
   * @return The default after the check, and the reasons.
   */
  @WorkflowMethod(name = "CheckModelsWorkflow")
  CheckReport run(CheckRequest request);
}
