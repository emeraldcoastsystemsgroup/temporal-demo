/*
 * An invoice worker for one version of the code. `releases/worker.py` in Java.
 *
 *     ./bin/java releases.Worker --build v1
 *     ./bin/java releases.Worker --build v2
 *
 * It tells the service its deployment and build, which is what lets the service send each invoice to the right one.
 * The deployment is `invoices-java`, so the Java versions are released apart from Python's.
 *
 * Ctrl-C kills it at once, like a crash; SIGTERM drains it gracefully (see `blocks.Runner`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package releases;

import blocks.Args;
import blocks.Runner;
import io.temporal.common.WorkerDeploymentVersion;
import io.temporal.worker.WorkerDeploymentOptions;
import io.temporal.worker.WorkflowImplementationOptions;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** The program that runs an invoice worker. */
public final class Worker {
  /** Each build's workflow code. In life these are two container images, not two classes in one. */
  public static final Map<String, Class<? extends InvoiceWorkflow>> CODE = code();

  /**
   * Makes the patched code note its change in the search attribute {@code TemporalChangeVersion} as well as in the
   * history, as Python's {@code workflow.patched} does. So the invoices that took the new path can be found in both
   * languages, and counted before the question about the change is deleted. Java writes {@code early-discount-1} there,
   * the change and its version; Python writes {@code early-discount}.
   */
  public static final WorkflowImplementationOptions FINDABLE =
      WorkflowImplementationOptions.newBuilder().setEnableUpsertVersionSearchAttributes(true).build();

  private Worker() {}

  /**
   * Run an invoice worker until stopped.
   *
   * @param line The command line: --build, and --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Args args =
        Runner.options("Run an invoice worker.", Shared.TASK_QUEUE, "i1")
            .option("--build", null, "which version of the code this worker runs: v1 or v2")
            .parse(line);
    String build = args.text("--build");
    if (build == null) {
      refuse("the following arguments are required: --build");
    } else if (!Shared.BUILDS.contains(build)) {
      refuse("argument --build: invalid choice: '" + build + "' (choose from 'v1', 'v2')");
    }
    WorkerDeploymentOptions deployment =
        WorkerDeploymentOptions.newBuilder()
            .setVersion(new WorkerDeploymentVersion(Shared.DEPLOYMENT, build))
            .setUseVersioning(true)
            .build();
    Class<? extends InvoiceWorkflow> code = Shared.patched() ? V2Patched.class : CODE.get(build);
    Runner.run(
        args,
        new Runner.With().worker(options -> options.setDeploymentOptions(deployment)),
        worker -> {
          worker.registerWorkflowImplementationTypes(FINDABLE, code);
          worker.registerActivitiesImplementations(new ActivitiesImpl());
        });
  }

  private static Map<String, Class<? extends InvoiceWorkflow>> code() {
    Map<String, Class<? extends InvoiceWorkflow>> code = new LinkedHashMap<>();
    code.put("v1", V1.class);
    code.put("v2", V2.class);
    return Collections.unmodifiableMap(code);
  }

  /** Say what is wrong with the command line and end the program with status 2, as Python's {@code argparse} does. */
  private static void refuse(String why) {
    System.err.println("error: " + why);
    System.exit(2);
  }
}
