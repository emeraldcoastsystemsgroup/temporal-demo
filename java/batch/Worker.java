/*
 * The batch worker: `./bin/java batch.Worker`. It runs both the parent and the statements. `batch/worker.py` in Java.
 *
 * Ctrl-C kills it at once, like a crash; SIGTERM drains it gracefully (see `blocks.Runner`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package batch;

import blocks.Runner;

/** The program that runs a batch worker. */
public final class Worker {
  private Worker() {}

  /**
   * Run a batch worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run a batch worker.", Shared.TASK_QUEUE, "s1").parse(line),
        worker -> {
          worker.registerWorkflowImplementationTypes(BatchWorkflowImpl.class, StatementWorkflowImpl.class);
          worker.registerActivitiesImplementations(new ActivitiesImpl());
        });
  }
}
