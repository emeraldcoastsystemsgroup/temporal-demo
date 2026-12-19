/*
 * The worker of one agent: `./bin/java handles.Worker --agent a`. `handles/worker.py` in Java. It holds that agent's
 * keyring, and no other, and polls {@code handles-<agent>-java}.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package handles;

import blocks.Args;
import blocks.Runner;
import handles.Keys.Keyring;

/** The program that runs one agent's worker. */
public final class Worker {
  private Worker() {}

  /**
   * Run the worker until stopped.
   *
   * @param line The command line: --agent, --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Args args =
        Runner.options("Run the worker of one agent, with that agent's keys.", null, "handles")
            .option("--agent", null, "the agent: a, b or another; its keys are HANDLES_KEY_<AGENT>")
            .parse(line);
    Keyring keyring = keyring(args.text("--agent"));
    System.out.println(keyring.describe());
    Runner.run(
        args,
        new Runner.With().queue(Shared.taskQueue(keyring.agent())),
        worker -> {
          worker.registerWorkflowImplementationTypes(HandleWorkflowImpl.class);
          worker.registerActivitiesImplementations(new ActivitiesImpl(keyring));
        });
  }

  /**
   * Read the keyring of the agent the command line names, or end the program with status 2, as {@code argparse} does.
   *
   * @param agent The agent, or null when the command line names none.
   * @return Its keyring.
   */
  static Keyring keyring(String agent) {
    if (agent == null) {
      System.err.println("error: the following arguments are required: --agent");
      System.exit(2);
    }
    try {
      return Keys.load(agent);
    } catch (IllegalArgumentException wrong) {
      System.err.println("error: " + wrong.getMessage());
      System.exit(2);
      throw wrong;
    }
  }
}
