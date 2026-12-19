/*
 * The name of the workflow that sends one statement: `StatementWorkflow` of `batch/workflows.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package batch;

import batch.Shared.Statement;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/** One customer's statement: render it, send it. */
@WorkflowInterface
public interface StatementWorkflow {
  /**
   * Run one statement to the end.
   *
   * @param statement The customer's statement.
   * @return What the mail service answered.
   */
  @WorkflowMethod(name = "StatementWorkflow")
  String run(Statement statement);
}
