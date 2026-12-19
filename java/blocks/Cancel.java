/*
 * What a workflow does about a request to cancel it: `blocks/cancel.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import io.temporal.activity.ActivityCancellationType;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.CanceledFailure;
import io.temporal.failure.ChildWorkflowFailure;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.Workflow;

/** Helpers for a workflow that takes its steps back when it is cancelled. */
public final class Cancel {
  /** On a cancel, wait until the step has stopped, so that whatever takes it back comes after it. */
  public static final ActivityCancellationType WAIT_FOR_THE_STEP =
      ActivityCancellationType.WAIT_CANCELLATION_COMPLETED;

  private Cancel() {}

  /**
   * Say whether somebody has asked to cancel this workflow.
   *
   * @return True once a cancel was asked for.
   */
  public static boolean cancelRequested() {
    return CancellationScope.current().isCancelRequested();
  }

  /** Raise a cancel that came while a step ran and did not stop it. */
  public static void stopIfCancelled() {
    if (cancelRequested()) {
      throw new CanceledFailure("cancelled while a step was finishing");
    }
  }

  /**
   * Say whether an error is a cancel, the workflow's own or that of a step or a child it waited for.
   *
   * @param error The error.
   * @return True for a cancel.
   */
  public static boolean isCancel(Throwable error) {
    if (error instanceof CanceledFailure) {
      return true;
    }
    boolean waited = error instanceof ActivityFailure || error instanceof ChildWorkflowFailure;
    return waited && error.getCause() instanceof CanceledFailure;
  }

  /**
   * Make the error with which a workflow ends as cancelled, from the cancel it caught.
   *
   * <p>A cancel that reached the workflow through a step it waited for is that step's failure. Thrown as it is, the
   * workflow would end as failed.
   *
   * @param error The cancel that was caught: {@code isCancel} said yes to it.
   * @return The error to throw once the cleanup is done.
   */
  public static CanceledFailure cancelled(Throwable error) {
    return error instanceof CanceledFailure ? (CanceledFailure) error : new CanceledFailure(error.getMessage());
  }

  /**
   * Do something after the workflow was cancelled. In a cancelled workflow every step fails at once, unless it is
   * asked for in here.
   *
   * @param work What to do, for example take back the steps that were done.
   */
  public static void afterwards(Runnable work) {
    Workflow.newDetachedCancellationScope(work).run();
  }
}
