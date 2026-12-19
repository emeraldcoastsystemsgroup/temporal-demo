/*
 * Wrapper 2 of 2: the chain itself, written the way you would write it anyway. `pipeline/workflow.py` in Java.
 *
 *     Map<String, Object> step2Data = Processes.step1(initialData);
 *     Map<String, Object> step3Data = Processes.step2(step2Data);
 *
 * becomes
 *
 *     Map<String, Object> step2Data = steps.step1(initialData);
 *     Map<String, Object> step3Data = steps.step2(step2Data);
 *
 * Each call is recorded. If the machine running this dies after step 3, another worker picks it up at step 4 with
 * step 3's output, and steps 1 to 3 do not run again.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package pipeline;

import blocks.Policy;
import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.Map;

/** The chain of the five steps. */
public final class FiveStepProcessImpl implements FiveStepProcess {
  /** Timeout and retry policy for every step. */
  public static final ActivityOptions STEP =
      ActivityOptions.newBuilder()
          .setStartToCloseTimeout(Duration.ofSeconds(30)) // the longest one call may take
          .setRetryOptions(RetryOptions.newBuilder().setMaximumAttempts(5).build()) // leave it out to retry forever
          .build();

  /** Make the workflow. The worker makes one for each run it carries out. */
  public FiveStepProcessImpl() {}

  @Override
  public Map<String, Object> run(Map<String, Object> initialData) {
    Activities steps = Workflow.newActivityStub(Activities.class, step());
    Map<String, Object> step2Data = steps.step1(initialData);
    Map<String, Object> step3Data = steps.step2(step2Data);
    Map<String, Object> step4Data = steps.step3(step3Data);
    Map<String, Object> step5Data = steps.step4(step4Data);
    return steps.step5(step5Data);
  }

  /**
   * Make the options of this run's steps: {@code STEP}, and the task queue the run's memo names for its steps, if it
   * names
   * one. A run without that memo asks for its steps on its own task queue.
   */
  private static ActivityOptions step() {
    String elsewhere = Policy.stepsQueue();
    return elsewhere == null ? STEP : ActivityOptions.newBuilder(STEP).setTaskQueue(elsewhere).build();
  }
}
