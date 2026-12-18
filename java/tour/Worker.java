/*
 * The order worker: the process that runs the order workflow and its activities. `tour/worker.py` in Java.
 *
 * It is your program, on your computer. It connects out to the Temporal Service, asks the `orders-java` task queue
 * for work, runs it, and reports the result. The service never runs your code and never connects in to you.
 *
 *     ./bin/java tour.Worker                  one worker, 5 activities at a time
 *     ./bin/java tour.Worker --slots 20       a bigger one
 *     ./bin/java tour.Worker --name w2        a second worker (run it in another terminal)
 *
 * Ctrl-C kills it at once, like a crash; SIGTERM drains it gracefully (see `blocks.Runner`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tour;

import blocks.Runner;

/** The program that runs an order worker. */
public final class Worker {
  private Worker() {}

  /**
   * Run an order worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run an order worker.", Shared.TASK_QUEUE).parse(line),
        worker -> {
          worker.registerWorkflowImplementationTypes(OrderWorkflowImpl.class);
          worker.registerActivitiesImplementations(new ActivitiesImpl());
        });
  }
}
