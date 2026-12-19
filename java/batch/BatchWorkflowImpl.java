/*
 * The batch as a parent workflow that starts one child workflow per statement: `BatchWorkflow` of
 * `batch/workflows.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package batch;

import batch.Shared.BatchRequest;
import batch.Shared.Statement;
import blocks.Cancel;
import blocks.Policy;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.api.enums.v1.WorkflowIdReusePolicy;
import io.temporal.client.WorkflowExecutionAlreadyStarted;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.CanceledFailure;
import io.temporal.workflow.Async;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;

/**
 * The batch's process.
 *
 * <p>Python gives every statement a coroutine of its own, which costs next to nothing. In Java the same would be a
 * real thread for each statement, and a worker has 600 threads for all its workflows. So one thread starts the
 * children here, as many at a time as there is room for, and each child's end is counted where its result arrives.
 * The children start in the same order, and as many are open at once, as in Python.
 */
public final class BatchWorkflowImpl implements BatchWorkflow {
  /** Make the workflow. The worker makes one for each run it carries out. */
  public BatchWorkflowImpl() {}

  private static final Logger LOG = Workflow.getLogger(BatchWorkflowImpl.class);
  private static final String BATCH_PREFIX = "batch-";

  /** What Python's SDK says, and ends the batch with, when a statement's workflow id is in use. */
  private static final String ID_IN_USE = "Workflow execution already started";

  private int started;
  private int open;
  private int sent;
  private final List<Integer> failed = new ArrayList<>();
  private int total;
  private boolean idInUse;

  @Override
  public Map<String, Object> run(BatchRequest request) {
    total = request.count;
    try {
      for (int next = 1; next <= request.count; next++) {
        int number = next;
        Workflow.await(() -> open < request.atOnce); // waits here while as many statements are open as may be
        open += 1;
        started += 1;
        send(request, number)
            .handle(
                (answer, failure) -> {
                  count(number, failure);
                  open -= 1;
                  return answer;
                });
        // After the start, not before it: in Python the statement that waited for the room takes it before the
        // batch hears that another could not start, and the two histories are the same to the last event.
        stopIfAnIdIsInUse();
      }
      Workflow.await(() -> idInUse || sent + failed.size() == total);
      stopIfAnIdIsInUse();
    } catch (CanceledFailure cancelled) {
      if (started == total) {
        // The cancel went on to the statements that are open. With none left to start, Python waits until each has
        // ended and counts it; with some left, it ends at once. `asyncio.gather` makes that difference.
        Cancel.afterwards(() -> Workflow.await(() -> open == 0));
      }
      throw cancelled;
    }
    List<Integer> numbers = new ArrayList<>(failed);
    Collections.sort(numbers);
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("sent", sent);
    result.put("failed", failed.size());
    result.put("failed_numbers", numbers);
    return result;
  }

  /**
   * Start one statement as a child workflow. It runs on this workflow's task queue, so in this language.
   *
   * @param request The batch.
   * @param number The statement's number in the batch.
   * @return What the mail service will have answered.
   */
  private static Promise<String> send(BatchRequest request, int number) {
    String batch =
        request.batchId.startsWith(BATCH_PREFIX) ? request.batchId.substring(BATCH_PREFIX.length()) : request.batchId;
    // What Python's SDK asks for when nothing is said. The Java SDK leaves both to the service.
    ChildWorkflowOptions.Builder options =
        ChildWorkflowOptions.newBuilder()
            .setWorkflowId("statement-" + batch + "-" + number)
            .setParentClosePolicy(ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE)
            .setWorkflowIdReusePolicy(WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE);
    String elsewhere = Policy.stepsQueue();
    if (elsewhere != null) {
      // A child has a memo of its own: tell it too where this run's steps are asked for.
      options.setMemo(Collections.singletonMap(Policy.STEPS_QUEUE, (Object) elsewhere));
    }
    StatementWorkflow child = Workflow.newChildWorkflowStub(StatementWorkflow.class, options.build());
    return Async.function(child::run, new Statement(request.batchId, number, request.stepSeconds));
  }

  /**
   * Count a statement that ended. A failure is counted, not raised.
   *
   * @param number The statement's number in the batch.
   * @param failure Why the child workflow failed, or null when it sent the statement.
   */
  private void count(int number, RuntimeException failure) {
    if (failure == null) {
      sent += 1;
    } else if (failure.getCause() instanceof WorkflowExecutionAlreadyStarted) {
      idInUse = true; // it never started, so it is not a statement that failed: Python ends the batch for it
    } else {
      LOG.warn("statement {} failed", number);
      failed.add(number);
    }
  }

  /** End the batch as failed when a statement could not start, with the words Python's SDK has for it. */
  private void stopIfAnIdIsInUse() {
    if (idInUse) {
      throw ApplicationFailure.newFailure(ID_IN_USE, "");
    }
  }

  @Override
  public Map<String, Integer> progress() {
    Map<String, Integer> progress = new LinkedHashMap<>();
    progress.put("started", started);
    progress.put("done", sent + failed.size());
    progress.put("sent", sent);
    progress.put("failed", failed.size());
    progress.put("total", total);
    return progress;
  }

  @Override
  public String stage() {
    String failures = failed.isEmpty() ? "" : ", " + failed.size() + " failed";
    return sent + " of " + total + " statements sent" + failures;
  }
}
