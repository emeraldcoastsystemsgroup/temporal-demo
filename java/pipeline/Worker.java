/*
 * The program that runs the five-step process. Run it on any machine that can reach the APIs. `pipeline/worker.py`
 * in Java.
 *
 *     ./bin/java pipeline.Worker
 *
 * It connects out to Temporal and asks for work on the `five-steps-java` task queue. Run it on three machines and
 * Temporal spreads the work across all three; nothing else changes.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package pipeline;

import blocks.Runner;

/** The program that runs a five-step worker. */
public final class Worker {
  private Worker() {}

  /**
   * Run a five-step worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run a five-step worker.", FiveStepProcess.TASK_QUEUE, "p1").parse(line),
        worker -> {
          worker.registerWorkflowImplementationTypes(FiveStepProcessImpl.class);
          worker.registerActivitiesImplementations(new ActivitiesImpl());
        });
  }
}
