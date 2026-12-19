/*
 * The agent's workers. `agent/worker.py` in Java.
 *
 *     ./bin/java agent.Worker                 the workflows, the model calls, the ordinary tools and the comparisons
 *     ./bin/java agent.Worker --privileged    shop order and shop decide, on agent-privileged-java, and nothing else
 *
 * The two are separate processes so that only one of them needs the right to change something in the order system.
 * Ctrl-C kills a worker at once, like a crash; SIGTERM drains it (see `blocks.Runner`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import blocks.Args;
import blocks.Runner;

/** The program that runs an agent worker. */
public final class Worker {
  private Worker() {}

  /**
   * Run an agent worker until stopped.
   *
   * @param line The command line: --name, --slots, --grace, --queue and --privileged.
   */
  public static void main(String[] line) {
    Args args =
        Runner.options("Run an agent worker.", null, "a1")
            .flag("--privileged", "serve " + Shared.PRIVILEGED_QUEUE + ": shop order and decide")
            .parse(line);
    // Without --queue, the agent's worker serves agent-java and the privileged one agent-privileged-java.
    if (args.given("--privileged")) {
      Runner.run(
          args,
          new Runner.With().queue(Shared.PRIVILEGED_QUEUE),
          worker -> worker.registerActivitiesImplementations(new PrivilegedImpl()));
      return;
    }
    Runner.run(
        args,
        new Runner.With().queue(Shared.TASK_QUEUE),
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
