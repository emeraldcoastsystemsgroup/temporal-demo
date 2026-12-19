/*
 * Work on a text through its handle: `./bin/java handles.Start --agent a "text"`. `handles/start.py` in Java.
 *
 * The caller holds the agent's keys: it seals the text on its own side, starts the workflow with the handle, and opens
 * the result. Temporal sees the two handles and nothing else. The agent's worker must run
 * (`./bin/java handles.Worker --agent a`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package handles;

import agent.Shared.BlobRef;
import blocks.Args;
import blocks.Connect;
import handles.Keys.Keyring;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** The program that seals a text, has its agent work on it, and prints the result. */
public final class Start {
  private Start() {}

  /**
   * Seal the text, start the run, and print the result once it is opened.
   *
   * @param line The command line: the text, --agent, and --queue.
   */
  public static void main(String[] line) {
    List<String> texts = new ArrayList<>();
    List<String> options = new ArrayList<>();
    for (int at = 0; at < line.length; at++) {
      if (!line[at].startsWith("-")) {
        texts.add(line[at]);
        continue;
      }
      options.add(line[at]);
      if (!line[at].contains("=") && at + 1 < line.length) {
        options.add(line[++at]);
      }
    }
    Args args =
        new Args("Work on a text through its handle.\n\npositional arguments:\n  text")
            .option("--agent", null, "the agent whose data the text is: a, b or another")
            .option("--queue", null, "the task queue to start the run on; the agent's own when not given")
            .parse(options.toArray(new String[0]));
    if (texts.size() != 1 || args.text("--agent") == null) {
      String missing = args.text("--agent") == null ? "--agent" + (texts.isEmpty() ? ", text" : "") : "text";
      System.err.println(
          texts.size() > 1
              ? "error: unrecognized arguments: " + String.join(" ", texts.subList(1, texts.size()))
              : "error: the following arguments are required: " + missing);
      System.exit(2);
    }
    Keyring keyring = Worker.keyring(args.text("--agent"));
    BlobRef task = Sealed.put(texts.get(0).getBytes(StandardCharsets.UTF_8), keyring);
    String queue = args.given("--queue") ? args.text("--queue") : Shared.taskQueue(keyring.agent());
    String id = Shared.workflowId(task);
    WorkflowOptions started = WorkflowOptions.newBuilder().setWorkflowId(id).setTaskQueue(queue).build();
    WorkflowStub run = Connect.connect().newUntypedWorkflowStub(Shared.WORKFLOW, started);
    run.start(task);
    System.out.println("started " + id);
    BlobRef result = run.getResult(BlobRef.class);
    System.out.println(new String(Sealed.get(result, keyring), StandardCharsets.UTF_8));
    System.exit(0);
  }
}
