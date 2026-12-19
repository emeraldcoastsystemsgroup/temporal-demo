/*
 * The worker beside n8n: `./bin/java n8n.Worker`. It runs in n8n's pod and speaks to it inside that pod only.
 * `n8n/worker.py` in Java.
 *
 * The wrapper inside n8n starts a run on the task queue its variable TEMPORAL_TASK_QUEUE names. For this worker to
 * follow n8n's runs, n8n is started with `TEMPORAL_TASK_QUEUE=n8n-java`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import blocks.Runner;

/** The program that runs the worker beside n8n. */
public final class Worker {
  private Worker() {}

  /**
   * Run the worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run the worker beside n8n.", Shared.TASK_QUEUE, "n8n").parse(line),
        worker -> {
          worker.registerWorkflowImplementationTypes(N8nWorkflowImpl.class);
          worker.registerActivitiesImplementations(new ActivitiesImpl());
        });
  }
}
