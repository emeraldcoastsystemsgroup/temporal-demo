/*
 * The batch workflow's name, and the names of what a client may ask it: those of `BatchWorkflow` in
 * `batch/workflows.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package batch;

import batch.Shared.BatchRequest;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.util.Map;

/**
 * Start every statement as a child, a limited number at a time, and wait for all of them.
 *
 * <p>A statement that fails is counted and the others go on: the parent never fails because of one child, so it never
 * ends the children that are still running.
 */
@WorkflowInterface
public interface BatchWorkflow {
  /**
   * Run the batch to the end; return how many were sent and which failed.
   *
   * @param request How many statements to send, and how many at once.
   * @return How many were sent, how many failed, and the numbers of those that failed, under {@code sent},
   * {@code failed} and
   *     {@code failed_numbers}.
   */
  @WorkflowMethod(name = "BatchWorkflow")
  Map<String, Object> run(BatchRequest request);

  /**
   * How far the batch is: {@code done} counts the statements that ended, sent or failed.
   *
   * @return The counts under {@code started}, {@code done}, {@code sent}, {@code failed} and {@code total}.
   */
  @QueryMethod(name = "progress")
  Map<String, Integer> progress();

  /**
   * Where the batch is now, in words.
   *
   * @return The stage.
   */
  @QueryMethod(name = "stage")
  String stage();
}
