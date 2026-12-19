/*
 * The worker of the trial requests that n8n starts: `./bin/java n8n.Worker`. `n8n/worker.py` in Java. It runs in a pod
 * of its own, and carries out the requests that n8n starts on the task queue {@code n8n-java}.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import blocks.Runner;

/** The program that runs the worker of the trial requests. */
public final class Worker {
  private Worker() {}

  /**
   * Run the worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run the worker of the trial requests that n8n starts.", Shared.TASK_QUEUE, "n8n").parse(line),
        worker -> {
          worker.registerWorkflowImplementationTypes(TrialRequestWorkflowImpl.class);
          worker.registerActivitiesImplementations(new ActivitiesImpl());
        });
  }
}
