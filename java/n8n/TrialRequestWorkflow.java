/*
 * The name of the workflow that n8n's webhook starts, and of what a client may ask it: those of `n8n/workflow.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.util.Map;
import n8n.Shared.TrialRequest;

/** One trial request, from n8n's webhook to the customer's notice. */
@WorkflowInterface
public interface TrialRequestWorkflow {
  /**
   * Carry out the request.
   *
   * @param trial The request, as n8n received it.
   * @return How the process ended under {@code state}, and its last step under {@code last}.
   */
  @WorkflowMethod(name = "TrialRequestWorkflow")
  Map<String, String> run(TrialRequest trial);

  /**
   * Return the step the process is at.
   *
   * @return The step's label; {@code starting} before the first step, {@code completed} after the last.
   */
  @QueryMethod(name = "stage")
  String stage();
}
