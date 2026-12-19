/*
 * The release script's worker: `./bin/java script.Worker`. `script/worker.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package script;

import blocks.Runner;

/** The program that runs the release script's worker. */
public final class Worker {
  private Worker() {}

  /**
   * Run the worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run the release script's worker.", Shared.TASK_QUEUE, "script").parse(line),
        worker -> {
          worker.registerWorkflowImplementationTypes(ReleaseScriptWorkflowImpl.class);
          worker.registerActivitiesImplementations(new ActivitiesImpl());
        });
  }
}
