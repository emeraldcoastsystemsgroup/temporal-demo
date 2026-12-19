/*
 * Release steps for a versioned worker deployment: make a version current, see what each one still runs.
 * `releases/deploy.py` in Java, for the deployment of the Java workers.
 *
 *     ./bin/java releases.Deploy current v2      send new invoices to version 2
 *     ./bin/java releases.Deploy status          the versions and whether they have drained
 *
 * The same steps from the Temporal CLI: `bin/temporal worker deployment set-current-version` and `describe`, with
 * `--deployment-name invoices-java`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package releases;

import blocks.Connect;
import io.grpc.StatusRuntimeException;
import io.temporal.api.deployment.v1.WorkerDeploymentInfo;
import io.temporal.api.workflowservice.v1.DescribeWorkerDeploymentRequest;
import io.temporal.api.workflowservice.v1.SetWorkerDeploymentCurrentVersionRequest;
import io.temporal.client.WorkflowClient;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** The program that carries out one release step, and the steps for other programs to call. */
public final class Deploy {
  /**
   * How long {@code setCurrent} waits for a version's workers to have registered, in seconds, unless told otherwise.
   */
  public static final double WAIT_SECONDS = 30;

  private Deploy() {}

  /**
   * Send new invoices to this version. Waits for its workers to have registered: the service refuses before.
   *
   * @param client The connection to Temporal.
   * @param buildId The version that new invoices start on.
   * @param waitSeconds How long to wait for the version's workers to register.
   */
  public static void setCurrent(WorkflowClient client, String buildId, double waitSeconds) {
    long deadline = System.nanoTime() + (long) (waitSeconds * 1e9);
    SetWorkerDeploymentCurrentVersionRequest request =
        SetWorkerDeploymentCurrentVersionRequest.newBuilder()
            .setNamespace(client.getOptions().getNamespace())
            .setDeploymentName(Shared.DEPLOYMENT)
            .setBuildId(buildId)
            .setIdentity("release")
            .build();
    while (true) {
      try {
        client.getWorkflowServiceStubs().blockingStub().setWorkerDeploymentCurrentVersion(request);
        return;
      } catch (StatusRuntimeException refused) {
        if (System.nanoTime() > deadline) {
          throw refused;
        }
        try {
          Thread.sleep(500);
        } catch (InterruptedException stopped) {
          Thread.currentThread().interrupt();
          throw refused;
        }
      }
    }
  }

  /**
   * List each version with its role: current, draining (still has running invoices), or drained (can be stopped).
   *
   * @param client The connection to Temporal.
   * @return One entry for each version, with its build id under {@code version} and its role under {@code role}.
   */
  public static List<Map<String, String>> versions(WorkflowClient client) {
    DescribeWorkerDeploymentRequest request =
        DescribeWorkerDeploymentRequest.newBuilder()
            .setNamespace(client.getOptions().getNamespace())
            .setDeploymentName(Shared.DEPLOYMENT)
            .build();
    WorkerDeploymentInfo info =
        client.getWorkflowServiceStubs().blockingStub().describeWorkerDeployment(request).getWorkerDeploymentInfo();
    String current = info.getRoutingConfig().getCurrentDeploymentVersion().getBuildId();
    List<Map<String, String>> rows = new ArrayList<>();
    for (WorkerDeploymentInfo.WorkerDeploymentVersionSummary summary : info.getVersionSummariesList()) {
      String build = summary.getDeploymentVersion().getBuildId();
      String drainage = summary.getDrainageStatus().name().replace("VERSION_DRAINAGE_STATUS_", "");
      Map<String, String> row = new LinkedHashMap<>();
      row.put("version", build);
      row.put(
          "role",
          build.equals(current) ? "current" : drainage.toLowerCase(Locale.ROOT).replace("unspecified", "inactive"));
      rows.add(row);
    }
    rows.sort(Comparator.comparing(row -> row.get("version")));
    return rows;
  }

  /**
   * Count the processes that are still pinned to a version. Its workers may be stopped when this reaches zero.
   *
   * @param client The connection to Temporal.
   * @param buildId The version to ask about.
   * @return The number of processes pinned to it.
   */
  public static long stillRunning(WorkflowClient client, String buildId) {
    String query =
        "TemporalWorkerDeploymentVersion = '" + Shared.DEPLOYMENT + ":" + buildId + "' AND ExecutionStatus = 'Running'";
    return client.countWorkflows(query).getCount();
  }

  /**
   * Run one release step from the command line.
   *
   * @param line The command line: {@code current} and a build, or {@code status}.
   */
  public static void main(String[] line) {
    String step = line.length > 0 ? line[0] : null;
    String build = line.length > 1 ? line[1] : null;
    if (step == null) {
      refuse("the following arguments are required: step");
    } else if (!step.equals("current") && !step.equals("status")) {
      refuse("argument step: invalid choice: '" + step + "' (choose from 'current', 'status')");
    } else if (build != null && !Shared.BUILDS.contains(build)) {
      refuse("argument build: invalid choice: '" + build + "' (choose from 'v1', 'v2')");
    } else if (line.length > 2) {
      refuse("unrecognized arguments: " + line[2]);
    }
    WorkflowClient client = Connect.connect();
    if ("current".equals(step)) {
      if (build == null) {
        refuse("name the version: v1 or v2");
      }
      setCurrent(client, build, WAIT_SECONDS);
    }
    for (Map<String, String> row : versions(client)) {
      System.out.println(row.get("version") + ": " + row.get("role"));
    }
    System.exit(0);
  }

  /** Say what is wrong with the command line and end the program with status 2, as Python's {@code argparse} does. */
  private static void refuse(String why) {
    System.err.println("error: " + why);
    System.exit(2);
  }
}
