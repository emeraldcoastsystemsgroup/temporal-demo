/*
 * One workflow for each price: `QuoteWorkflow` of `busy/workflow.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package busy;

import blocks.Policy;
import busy.Shared.Quote;
import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;

/** The price's process: one step, tried again until the partner answers. */
public final class QuoteWorkflowImpl implements QuoteWorkflow {
  /**
   * Try a refused request again every half second. A refusal that says when to come back is tried again then: the
   * step's failure carries that time, and the Temporal Service keeps to it.
   */
  public static final RetryOptions TWICE_A_SECOND =
      RetryOptions.newBuilder().setInitialInterval(Duration.ofMillis(500)).setBackoffCoefficient(1.0).build();

  /** Make the workflow. The worker makes one for each run it carries out. */
  public QuoteWorkflowImpl() {}

  @Override
  public double run(Quote quote) {
    ActivityOptions.Builder options =
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(10))
            .setRetryOptions(TWICE_A_SECOND)
            .setSummary("Ask the partner for a price");
    // The step is asked for on this run's own queue, unless the run's memo names another: `blocks.Policy`.
    String elsewhere = Policy.stepsQueue();
    if (elsewhere != null) {
      options.setTaskQueue(elsewhere);
    }
    return Workflow.newActivityStub(Activities.Quotes.class, options.build()).askPartner(quote);
  }
}
