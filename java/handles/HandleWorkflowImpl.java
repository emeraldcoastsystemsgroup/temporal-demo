/*
 * `HandleWorkflow`: work on an agent's data through its handle, on that agent's worker, without seeing the data.
 * `handles/workflow.py` in Java.
 *
 * The workflow takes a handle and returns a handle. It asks for one activity, {@code work}, on the task queue of the
 * handle's agent, where only that agent's worker listens: the worker that holds the agent's key. The workflow's state,
 * its input, the activity's input and result and the workflow's result are handles, so the history holds no plaintext,
 * encrypted or not. A replay of the history runs no activity, so it needs no key at all.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package handles;

import agent.Shared.BlobRef;
import blocks.Policy;
import io.temporal.activity.ActivityOptions;
import io.temporal.workflow.Workflow;

/** One piece of work on one agent's data, by handle. */
public final class HandleWorkflowImpl implements HandleWorkflow {
  /** How long the work on one handle may take. */
  public static final double STEP_SECONDS = 5.0;

  /** Make the workflow. The worker makes one for each run it carries out. */
  public HandleWorkflowImpl() {}

  @Override
  public BlobRef run(BlobRef task) {
    ActivityOptions.Builder options = Policy.stepOptions(STEP_SECONDS, "work on a handle of agent " + task.scope);
    // The handle's agent decides where its data is opened: on its own queue, unless the memo names another.
    if (Policy.stepsQueue() == null) {
      options.setTaskQueue(Shared.taskQueue(task.scope));
    }
    return Workflow.newActivityStub(Activities.class, options.build()).work(task);
  }
}
