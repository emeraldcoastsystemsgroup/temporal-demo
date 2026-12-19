/*
 * The purchase worker: `./bin/java purchase.Worker`. Ctrl-C kills it at once; SIGTERM drains it. `purchase/worker.py`
 * in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package purchase;

import blocks.Runner;

/** The program that runs a purchase worker. */
public final class Worker {
  private Worker() {}

  /**
   * Run a purchase worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run a purchase worker.", Shared.TASK_QUEUE, "b1").parse(line),
        worker -> {
          worker.registerWorkflowImplementationTypes(PurchaseWorkflowImpl.class);
          worker.registerActivitiesImplementations(new ActivitiesImpl());
        });
  }
}
