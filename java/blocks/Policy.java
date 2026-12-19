/*
 * Timeouts and retry rules that every workflow's steps share: `blocks/policy.py` in Java.
 *
 * A workflow asks for a step with `Policy.steps(Activities.class, seconds, "Charge $50.00")`, and calls a method of
 * what it gets.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;

/** The options of a step, the same for every workflow. */
public final class Policy {
  /** A step that stops heartbeating this long is treated as lost (its worker died) and is retried elsewhere. */
  public static final Duration HEARTBEAT_TIMEOUT = Duration.ofSeconds(3);

  /**
   * Retry a failed step after 1 s, then 2, 4, 8, then every 10 s, with no attempt limit.
   *
   * <p>Written in code, enforced by the Temporal Service: no worker runs a retry loop.
   */
  public static final RetryOptions STEP_RETRY =
      RetryOptions.newBuilder()
          .setInitialInterval(Duration.ofSeconds(1))
          .setBackoffCoefficient(2.0)
          .setMaximumInterval(Duration.ofSeconds(10))
          .build();

  /**
   * The name under which a run's memo may say which task queue its steps are asked for on.
   *
   * <p>A run without it asks on its own task queue, where the worker of its own language has the steps. A test, or a
   * person who wants the workflow of one language with the steps of another, starts the run with this in its memo.
   * {@code blocks/policy.py} reads the same name.
   */
  public static final String STEPS_QUEUE = "steps_queue";

  private Policy() {}

  /**
   * Make the options for a step expected to take {@code seconds}.
   *
   * @param seconds How long one attempt of the step is expected to take.
   * @param summary The step's label in the history: the Temporal Web UI and the watch screen show it. May be null.
   * @return The timeouts, the retry rule and the label, to add to or to build.
   */
  public static ActivityOptions.Builder stepOptions(double seconds, String summary) {
    ActivityOptions.Builder options =
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(seconds(seconds + 10))
            .setHeartbeatTimeout(HEARTBEAT_TIMEOUT)
            .setRetryOptions(STEP_RETRY);
    if (summary != null && !summary.isEmpty()) {
      options.setSummary(summary);
    }
    String elsewhere = stepsQueue();
    if (elsewhere != null) {
      options.setTaskQueue(elsewhere);
    }
    return options;
  }

  /**
   * Read from the run's memo which task queue its steps are asked for on.
   *
   * @return The task queue, or null when the memo names none: then the steps are asked for on the run's own.
   */
  public static String stepsQueue() {
    Object named = Workflow.getMemo(STEPS_QUEUE, String.class);
    return named == null ? null : named.toString();
  }

  /**
   * Make the same options for a step that the workflow can do without: it gives up after a few tries.
   *
   * @param seconds How long one attempt of the step is expected to take.
   * @param tries How many attempts it gets.
   * @param summary The step's label in the history. May be null.
   * @return The options.
   */
  public static ActivityOptions.Builder limitedOptions(double seconds, int tries, String summary) {
    RetryOptions retry =
        RetryOptions.newBuilder()
            .setInitialInterval(Duration.ofSeconds(1))
            .setBackoffCoefficient(2.0)
            .setMaximumAttempts(tries)
            .build();
    return stepOptions(seconds, summary).setRetryOptions(retry);
  }

  /**
   * Make the steps of one kind, to call one of.
   *
   * @param kind The interface that names the steps.
   * @param seconds How long one attempt of the step is expected to take.
   * @param summary The step's label in the history. May be null.
   * @param <T> The interface.
   * @return The steps.
   */
  public static <T> T steps(Class<T> kind, double seconds, String summary) {
    return Workflow.newActivityStub(kind, stepOptions(seconds, summary).build());
  }

  /**
   * Turn seconds, with their fraction, into a length of time.
   *
   * @param seconds The seconds.
   * @return The length of time.
   */
  public static Duration seconds(double seconds) {
    return Duration.ofMillis(Math.round(seconds * 1000));
  }
}
