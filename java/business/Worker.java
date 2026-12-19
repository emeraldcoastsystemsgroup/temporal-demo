/*
 * The business workers: `./bin/java business.Worker --role general | payments | finance`. `business/worker.py` in
 * Java.
 *
 * The same program in three roles, so each step runs where it can:
 *
 *     general    the workflows and the calls any worker may make; in Kubernetes, as many as needed
 *     payments   the only worker that has the payment provider's key; in Kubernetes
 *     finance    beside the finance system, outside the cluster. It connects out to Temporal, so the firewall in
 *                front of that system stays closed. The system serves one connection, so the worker takes one step
 *                at a time.
 *
 * Each role has a task queue of its own: Python's name with `-java` at its end.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import blocks.Args;
import blocks.Runner;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** The program that runs a business worker. */
public final class Worker {
  /** The task queue of each role. */
  public static final Map<String, String> ROLES = roles();

  private Worker() {}

  private static Map<String, String> roles() {
    Map<String, String> roles = new LinkedHashMap<>();
    roles.put("general", Shared.GENERAL);
    roles.put("payments", Shared.PAYMENTS);
    roles.put("finance", Shared.FINANCE);
    return Collections.unmodifiableMap(roles);
  }

  /**
   * Run a worker in one role until stopped.
   *
   * @param line The command line: --role, --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    // No queue is named here: without `--queue` it is the role's.
    Args args =
        Runner.options("Run a business worker.", null, "general")
            .option("--role", "general", "what it does: " + String.join(", ", ROLES.keySet()))
            .parse(line);
    String role = args.text("--role");
    if (!ROLES.containsKey(role)) {
      String choices = "'" + String.join("', '", ROLES.keySet()) + "'";
      System.err.println("error: argument --role: invalid choice: '" + role + "' (choose from " + choices + ")");
      System.exit(2);
    }
    if (role.equals("finance")) {
      args.parse(new String[] {"--slots", "1"}); // whatever the command line says
    }
    Runner.run(
        args,
        new Runner.With().queue(ROLES.get(role)),
        worker -> {
          if (role.equals("general")) {
            worker.registerWorkflowImplementationTypes(
                OrderToCashWorkflowImpl.class, OnboardingWorkflowImpl.class, SubscriptionWorkflowImpl.class);
            worker.registerActivitiesImplementations(new ActivitiesImpl.General());
          } else if (role.equals("payments")) {
            worker.registerActivitiesImplementations(new ActivitiesImpl.Payments());
          } else {
            worker.registerActivitiesImplementations(new ActivitiesImpl.Finance());
          }
        });
  }
}
