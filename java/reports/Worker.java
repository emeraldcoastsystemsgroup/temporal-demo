/*
 * The report worker: `./bin/java reports.Worker`. `reports/worker.py` in Java.
 *
 * Ctrl-C kills it at once, like a crash; SIGTERM drains it gracefully (see `blocks.Runner`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package reports;

import blocks.Runner;

/** The program that runs a report worker. */
public final class Worker {
  private Worker() {}

  /**
   * Run a report worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run a report worker.", Shared.TASK_QUEUE, "r1").parse(line),
        worker -> {
          worker.registerWorkflowImplementationTypes(ReportWorkflowImpl.class);
          worker.registerActivitiesImplementations(new ActivitiesImpl());
        });
  }
}
