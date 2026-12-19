/*
 * The name of the handles workflow: that of `handles/workflow.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package handles;

import agent.Shared.BlobRef;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/** One piece of work on one agent's data, by handle. */
@WorkflowInterface
public interface HandleWorkflow {
  /**
   * Have the handle's agent work on it.
   *
   * @param task The handle of the agent's input.
   * @return The handle of the agent's result.
   */
  @WorkflowMethod(name = "HandleWorkflow")
  BlobRef run(BlobRef task);
}
