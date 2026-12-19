/*
 * Release a version through Temporal: `./bin/java script.Start 2.4`. `script/start.py` in Java. A worker must run
 * (`./bin/java script.Worker`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package script;

import blocks.Args;
import blocks.Connect;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import java.util.Arrays;

/** The program that releases one version and prints the result. */
public final class Start {
  private Start() {}

  /**
   * Release the version the command line names, and print what the run returned.
   *
   * @param line The command line: the version, then --queue.
   */
  public static void main(String[] line) {
    if (line.length == 0 || line[0].startsWith("-")) {
      System.err.println("error: the following arguments are required: version");
      System.exit(2);
    }
    String version = line[0];
    Args args =
        new Args("Release a version through Temporal.")
            .option("--queue", Shared.TASK_QUEUE, "the task queue: " + Shared.PYTHON_TASK_QUEUE + " is Python's")
            .parse(Arrays.copyOfRange(line, 1, line.length));
    String id = Shared.workflowId(version);
    WorkflowOptions options = WorkflowOptions.newBuilder().setWorkflowId(id).setTaskQueue(args.text("--queue")).build();
    WorkflowStub run = Connect.connect().newUntypedWorkflowStub(Shared.WORKFLOW, options);
    run.start(version);
    System.out.println("started " + id);
    System.out.println(Shared.text(run.getResult(Object.class)));
    System.exit(0);
  }
}
