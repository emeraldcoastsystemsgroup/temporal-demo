/*
 * The name of the workflow that goes with one run in n8n, and of what a client may ask it: those of `n8n/workflow.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.util.Map;
import n8n.Shared.Start;

/** One run in n8n, kept by Temporal. */
@WorkflowInterface
public interface N8nWorkflow {
  /**
   * Follow the run to its end.
   *
   * @param start The request that started the run, and its first node.
   * @return The last node's name under {@code last}, and how the run ended under {@code state}.
   */
  @WorkflowMethod(name = "N8nWorkflow")
  Map<String, String> run(Start start);

  /**
   * Return the node n8n is at.
   *
   * @return The node's name; {@code starting} before the first node, {@code completed} after the last.
   */
  @QueryMethod(name = "stage")
  String stage();
}
