/*
 * The workflow that finds open tickets nobody told Temporal about: the interface of `SweepWorkflow` in
 * `tickets/workflow.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tickets;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.util.List;

/** Finds open tickets that have no workflow. A schedule runs it. */
@WorkflowInterface
public interface SweepWorkflow {
  /**
   * Look once.
   *
   * @return The tickets that had no workflow and have one now.
   */
  @WorkflowMethod(name = "SweepWorkflow")
  List<Integer> run();
}
