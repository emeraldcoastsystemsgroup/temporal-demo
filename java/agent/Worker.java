/*
 * The agent worker: the process that runs the agent's workflows and their steps. `agent/worker.py` in Java.
 *
 *     ./bin/java agent.Worker
 *
 * It needs the harness, which is one set of programs for the workers of both languages:
 * `python -m agent.harness`. Ctrl-C kills the worker at once, like a crash; SIGTERM drains it (see `blocks.Runner`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import blocks.Runner;

/** The program that runs an agent worker. */
public final class Worker {
  private Worker() {}

  /**
   * Run an agent worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run an agent worker.", Shared.TASK_QUEUE, "a1").parse(line),
        worker -> {
          worker.registerWorkflowImplementationTypes(
              ConversationWorkflowImpl.class,
              PostWorkflowImpl.class,
              CompareWorkflowImpl.class,
              CheckModelsWorkflowImpl.class);
          worker.registerActivitiesImplementations(new ActivitiesImpl(), new RerunImpl());
        });
  }
}
