/*
 * The wait inside a step that stands for a call to another system: `blocks/work.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import io.temporal.activity.Activity;
import io.temporal.activity.ActivityExecutionContext;
import io.temporal.client.ActivityWorkerShutdownException;

/** Waiting while heartbeating. */
public final class Work {
  /**
   * How often a step reports that it is alive, in milliseconds.
   *
   * <p>The SDK passes on at most one per 80% of the heartbeat timeout. On Temporal Cloud each one passed on is a
   * billed action.
   */
  public static final long HEARTBEAT_EVERY_MILLIS = 500;

  private Work() {}

  /**
   * Tell the service that this step is alive and still on it, and hear of a cancel: the SDK raises it here.
   *
   * <p>Every step of the demo heartbeats through this, not through the SDK's own call. A worker that was told to stop
   * (SIGTERM) gives its running steps time to finish, but the Java SDK ends their heartbeats at that moment, so the
   * service would take a step that needs longer than its heartbeat timeout for lost and run it again elsewhere.
   * From then on the heartbeat goes to the service directly.
   *
   * @param details What a later attempt of the step may read to go on where this one was. May be null.
   */
  public static void heartbeat(Object details) {
    ActivityExecutionContext context = Activity.getExecutionContext();
    try {
      context.heartbeat(details);
    } catch (ActivityWorkerShutdownException draining) {
      context.getWorkflowClient().newActivityCompletionClient().heartbeat(context.getTaskToken(), details);
    }
  }

  /**
   * Wait {@code seconds} while heartbeating.
   *
   * @param seconds How long the outside call is meant to take.
   */
  public static void work(double seconds) {
    long deadline = System.nanoTime() + (long) (seconds * 1e9);
    for (long left = deadline - System.nanoTime(); left > 0; left = deadline - System.nanoTime()) {
      heartbeat(null);
      try {
        Thread.sleep(Math.min(HEARTBEAT_EVERY_MILLIS, Math.max(1, left / 1_000_000)));
      } catch (InterruptedException stopped) {
        Thread.currentThread().interrupt();
        throw Activity.wrap(stopped);
      }
    }
  }
}
