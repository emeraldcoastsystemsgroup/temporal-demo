/*
 * A release, as code: test it, get advice, ask a person, deploy it, check it, and take it back if it fails.
 * `live/release.py` in Java. `Where.CodeLine` says which line of this file a release stands on.
 *
 * Change it, build it, and start a worker with the new code while a release runs: the release carries on.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import blocks.HumanTask;
import blocks.Policy;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.TemporalFailure;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.Arrays;

/** A release: test it, a model's advice, a person's yes, deploy, check, take back. */
public final class ReleaseWorkflowImpl extends HumanTask implements ReleaseWorkflow {
  /** How long a person has to answer. */
  private static final Duration LIMIT = Duration.ofMinutes(10);

  /** Make the workflow. The worker makes one for each run it carries out. */
  public ReleaseWorkflowImpl() {}

  @Override
  public String run(String version) {
    try {
      step("Run the tests").runTests(version);
    } catch (ActivityFailure failed) { // a failed test is not tried again: the release stops here
      return "stopped, " + message(failed);
    }
    try {
      ask("Ask the model").reviewRelease(version);
    } catch (ActivityFailure noAdvice) {
      Workflow.getLogger(ReleaseWorkflowImpl.class).warn("no advice: the model did not answer");
    }

    String answer = human.ask("Release " + version + "?", Arrays.asList("release", "stop"), LIMIT, "stop");
    if (answer.equals("stop")) {
      return "stopped, nothing was changed";
    }

    step("Deploy").deploy(version);
    if (Boolean.TRUE.equals(step("Check production").checkoutWorks())) {
      return "released " + version;
    }

    String before = step("Roll back").rollBack(version);
    return "rolled back to " + before;
  }

  /** Every step's timeouts and retries, and its label: tried again until it works. */
  private static Steps step(String summary) {
    return Policy.steps(Steps.class, 60, summary);
  }

  /** The same for the model, but it gets three tries. The release does not depend on it. */
  private static Steps ask(String summary) {
    return Workflow.newActivityStub(Steps.class, Policy.limitedOptions(30, 3, summary).build());
  }

  /** Read what a step said when it failed. */
  private static String message(ActivityFailure failed) {
    Throwable cause = failed.getCause();
    return cause instanceof TemporalFailure ? ((TemporalFailure) cause).getOriginalMessage() : failed.getMessage();
  }
}
