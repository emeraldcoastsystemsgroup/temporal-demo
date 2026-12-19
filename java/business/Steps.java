/*
 * How the business workflows run a step: on the right queue, with the standard timeouts and a label.
 * `business/steps.py` in Java.
 *
 * The steps are on three task queues, one for each kind of worker (`Activities`). A workflow asks for a step on the
 * queue of its own language. A run's memo may name another general queue under `steps_queue`, as for every feature
 * (`blocks.Policy`); here that names all three: what the name has after `business` is the ending of each. So
 * `steps_queue` = `business` sends the steps to Python's workers on `business`, `business-payments` and
 * `business-finance`, and `business-java` to Java's on the same names with `-java` at their end. A name that does not
 * begin with `business` is one queue for every step.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import blocks.Cancel;
import blocks.Policy;
import blocks.Runner;
import io.temporal.activity.ActivityOptions;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.TemporalFailure;
import io.temporal.workflow.Workflow;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

/** Runs one step of a business process, and says why a process could not go on. */
public final class Steps {
  /** How long one attempt of a step is expected to take, in seconds: each is one call to one system. */
  public static final double STEP_SECONDS = 5;

  /** Which task queue of the Python workers offers each kind of step. Java's has {@code -java} at its end. */
  public static final Map<Class<?>, String> QUEUE_OF = queues();

  private Steps() {}

  private static Map<Class<?>, String> queues() {
    Map<Class<?>, String> queues = new HashMap<>();
    queues.put(Activities.General.class, Shared.PYTHON_GENERAL);
    queues.put(Activities.Payments.class, Shared.PYTHON_PAYMENTS);
    queues.put(Activities.Finance.class, Shared.PYTHON_FINANCE);
    return Collections.unmodifiableMap(queues);
  }

  /**
   * Run one step, and stop there if the process was cancelled meanwhile, even when the step finished.
   *
   * @param summary The step's label in the Web UI.
   * @param kind The kind of worker that offers the step: {@code Activities.General}, {@code Payments} or {@code
   * Finance}.
   * @param call Calls the step on what it is given.
   * @param <S> The kind of worker.
   * @param <T> What the step returns.
   * @return What the step returned.
   */
  public static <S, T> T step(String summary, Class<S> kind, Function<S, T> call) {
    boolean cancelledBefore = Cancel.cancelRequested(); // steps that run after a cancel take things back: not stopped
    T result = stepOfNoReturn(summary, kind, call);
    if (!cancelledBefore) {
      Cancel.stopIfCancelled();
    }
    return result;
  }

  /**
   * Run one step on the queue whose workers offer it. If it finishes, a cancel that came meanwhile is too late.
   *
   * <p>There is no limit on how long a step may wait for a worker: while the only worker for a system is away, the
   * step waits in its queue.
   *
   * @param summary The step's label in the Web UI.
   * @param kind The kind of worker that offers the step.
   * @param call Calls the step on what it is given.
   * @param <S> The kind of worker.
   * @param <T> What the step returns.
   * @return What the step returned.
   */
  public static <S, T> T stepOfNoReturn(String summary, Class<S> kind, Function<S, T> call) {
    ActivityOptions options =
        Policy.stepOptions(STEP_SECONDS, summary)
            .setTaskQueue(queueOf(kind))
            .setCancellationType(Cancel.WAIT_FOR_THE_STEP)
            .build();
    return call.apply(Workflow.newActivityStub(kind, options));
  }

  /**
   * Find the task queue a kind of step is asked for on in this run.
   *
   * @param kind The kind of worker that offers the step.
   * @return The queue of this language's worker of that kind, or the one the run's memo sends its steps to.
   */
  public static String queueOf(Class<?> kind) {
    String queue = QUEUE_OF.get(kind);
    String named = Policy.stepsQueue();
    if (named == null || named.isEmpty()) {
      return queue + Runner.LANGUAGE;
    }
    // The memo names a general queue. What it has after `business` is the ending of all three queues.
    return named.startsWith(Shared.PYTHON_GENERAL) ? queue + named.substring(Shared.PYTHON_GENERAL.length()) : named;
  }

  /**
   * Say why a process could not go on, in the words of the system that refused a step.
   *
   * @param error The error that the step ended with.
   * @return The system's own message, or that somebody cancelled the process.
   */
  public static String reason(Throwable error) {
    if (Cancel.isCancel(error)) {
      return "somebody cancelled it";
    }
    Throwable cause = error instanceof ActivityFailure ? error.getCause() : null;
    if (cause instanceof TemporalFailure) {
      String said = ((TemporalFailure) cause).getOriginalMessage();
      if (said != null && !said.isEmpty()) {
        return said;
      }
    }
    return String.valueOf((cause != null ? cause : error).getMessage());
  }
}
