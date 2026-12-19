/*
 * The worker of the tickets: `tickets/worker.py` in Java.
 *
 *     ./bin/java tickets.Worker --name t1
 *
 * It runs where it can reach the ticket system, the shop's Kubernetes and the model. Its task queue is
 * `tickets-java`. Besides the two workflows it has the connector's one step for every operation of every product,
 * the sweep's step, and the steps of the Live code page that repair the shop.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tickets;

import blocks.Runner;

/** The program that runs a worker of the tickets. */
public final class Worker {
  private Worker() {}

  /**
   * Run a worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run a worker for the tickets.", Shared.QUEUE, "t1").parse(line),
        worker -> {
          worker.registerWorkflowImplementationTypes(TicketWorkflowImpl.class, SweepWorkflowImpl.class);
          worker.registerActivitiesImplementations(new connect.Call(), new SweepImpl(), new live.StepsImpl());
        });
  }
}
