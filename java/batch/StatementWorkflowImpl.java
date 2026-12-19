/*
 * One statement as a workflow of its own, the child of a batch: `StatementWorkflow` of `batch/workflows.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package batch;

import batch.Shared.Statement;
import blocks.Cancel;
import blocks.Policy;

/** The statement's process: two steps, one after the other. */
public final class StatementWorkflowImpl implements StatementWorkflow {
  /** Make the workflow. The worker makes one for each run it carries out. */
  public StatementWorkflowImpl() {}

  @Override
  public String run(Statement statement) {
    try {
      String document = Policy.steps(Activities.class, statement.stepSeconds, "Render").renderStatement(statement);
      return Policy.steps(Activities.class, statement.stepSeconds, "Send").sendStatement(statement, document);
    } catch (RuntimeException error) {
      // A cancel reaches the workflow as the failure of the step it waited for; it ends the run as cancelled.
      throw Cancel.isCancel(error) ? Cancel.cancelled(error) : error;
    }
  }
}
