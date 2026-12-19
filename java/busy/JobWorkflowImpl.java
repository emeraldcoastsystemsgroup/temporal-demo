/*
 * One workflow for each job: `JobWorkflow` of `busy/workflow.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package busy;

import blocks.Policy;
import busy.Shared.Job;
import io.temporal.activity.ActivityOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;

/** The job's process: one step. */
public final class JobWorkflowImpl implements JobWorkflow {
  /** Make the workflow. The worker makes one for each run it carries out. */
  public JobWorkflowImpl() {}

  @Override
  public String run(Job job) {
    ActivityOptions.Builder options =
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(10))
            .setSummary("A job for " + job.customer);
    // The step is asked for on this run's own queue, unless the run's memo names another: `blocks.Policy`.
    String elsewhere = Policy.stepsQueue();
    if (elsewhere != null) {
      options.setTaskQueue(elsewhere);
    }
    return Workflow.newActivityStub(Activities.Jobs.class, options.build()).doJob(job);
  }
}
