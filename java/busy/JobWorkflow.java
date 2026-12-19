/*
 * The job workflow's name: that of `JobWorkflow` in `busy/workflow.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package busy;

import busy.Shared.Job;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * One job of one customer.
 *
 * <p>What makes the queue fair is how a job is started, not what it does: with its customer's name as the fairness
 * key, the queue gives out the customers' work in turns.
 */
@WorkflowInterface
public interface JobWorkflow {
  /**
   * Do it.
   *
   * @param job The job.
   * @return Whose job was done.
   */
  @WorkflowMethod(name = "JobWorkflow")
  String run(Job job);
}
