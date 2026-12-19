/*
 * The five-step process's name and its task queues: those of `pipeline/workflow.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package pipeline;

import blocks.Runner;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.util.Map;

/** Run the five steps in order, each one's output feeding the next. */
@WorkflowInterface
public interface FiveStepProcess {
  /** The task queue the Python worker polls. A process started there is carried out by Python. */
  String PYTHON_TASK_QUEUE = "five-steps";

  /** The task queue this process is started on for Java, and its Java worker polls. */
  String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /**
   * Chain the five activities and return the final record.
   *
   * @param initialData The record to start from, with the customer's name.
   * @return The record after all five steps.
   */
  @WorkflowMethod(name = "FiveStepProcess")
  Map<String, Object> run(Map<String, Object> initialData);
}
