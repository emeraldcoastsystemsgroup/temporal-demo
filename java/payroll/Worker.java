/*
 * The payroll worker: `./bin/java payroll.Worker`. It holds the key, so it sees plain values. `payroll/worker.py` in
 * Java.
 *
 * Ctrl-C kills it at once, like a crash; SIGTERM drains it gracefully (see `blocks.Runner`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package payroll;

import blocks.Codec;
import blocks.Runner;

/** The program that runs a payroll worker. */
public final class Worker {
  private Worker() {}

  /**
   * Run a payroll worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run a payroll worker.", Shared.TASK_QUEUE, "k1").parse(line),
        new Runner.With().converter(Codec.encryptedConverter(Shared.codec())),
        worker -> {
          worker.registerWorkflowImplementationTypes(PayrollWorkflowImpl.class);
          worker.registerActivitiesImplementations(new ActivitiesImpl());
        });
  }
}
