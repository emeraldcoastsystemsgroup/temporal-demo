/*
 * Start a business process from the command line. `business/start.py` in Java.
 *
 *     ./bin/java business.Start order                        two laptops, to the invoice
 *     ./bin/java business.Start order --address Antarctica   the carrier refuses: everything is taken back
 *     ./bin/java business.Start customer --name "Sam Rivera" an unclear identity: a person decides
 *     ./bin/java business.Start subscription
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import blocks.Args;
import blocks.Connect;
import business.Shared.Application;
import business.Shared.Line;
import business.Shared.SalesOrder;
import business.Shared.Subscription;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** The program that starts an order, an application or a subscription. */
public final class Start {
  private static final List<String> PROCESSES = Arrays.asList("order", "customer", "subscription");
  private static final DateTimeFormatter TO_THE_MILLISECOND = DateTimeFormatter.ofPattern("HHmmssSSS");

  private Start() {}

  /**
   * Make a business key: the kind and the time.
   *
   * @param kind {@code sale}, {@code customer} or {@code subscription}.
   * @return The key, which is also the workflow's id.
   */
  public static String newId(String kind) {
    return kind + "-" + LocalTime.now().format(TO_THE_MILLISECOND);
  }

  /**
   * Make an order for laptops at $1,200.
   *
   * @param orderId The order's id.
   * @param quantity How many laptops.
   * @return The order, with the usual address, card and waits.
   */
  public static SalesOrder laptops(String orderId, int quantity) {
    List<Line> lines = new ArrayList<>();
    lines.add(new Line("laptop", quantity, 1200.0));
    return new SalesOrder(orderId, lines);
  }

  /**
   * Start the workflow for an input; its business key is the workflow id.
   *
   * @param client The connection to Temporal.
   * @param process The input of one of the three processes. Its class decides which workflow runs.
   * @param queue The queue of the general workers: {@code Shared.GENERAL} for Java's, {@code Shared.PYTHON_GENERAL} for
   * Python's.
   * @return The started workflow.
   */
  public static WorkflowStub start(WorkflowClient client, Object process, String queue) {
    String workflow;
    String id;
    if (process instanceof SalesOrder) {
      workflow = "OrderToCashWorkflow";
      id = ((SalesOrder) process).orderId;
    } else if (process instanceof Application) {
      workflow = "OnboardingWorkflow";
      id = ((Application) process).customerId;
    } else {
      workflow = "SubscriptionWorkflow";
      id = ((Subscription) process).subscriptionId;
    }
    WorkflowOptions options = WorkflowOptions.newBuilder().setWorkflowId(id).setTaskQueue(queue).build();
    WorkflowStub started = client.newUntypedWorkflowStub(workflow, options);
    started.start(process);
    return started;
  }

  /**
   * Start one process and print where to watch it.
   *
   * @param line The command line: the process, then --name, --address, --card and --queue.
   */
  public static void main(String[] line) {
    // The process is the one word that is not an option, wherever it stands. Every option here takes a value.
    String chosen = null;
    List<String> options = new ArrayList<>();
    for (int at = 0; at < line.length; at++) {
      boolean isOption = line[at].startsWith("-");
      if (!isOption && chosen == null) {
        chosen = line[at];
        continue;
      }
      options.add(line[at]);
      if (isOption && !line[at].contains("=") && !line[at].endsWith("-help") && at + 1 < line.length) {
        options.add(line[++at]);
      }
    }
    Args args =
        new Args("Start a business process: " + String.join(", ", PROCESSES) + ".")
            .option("--name", "Pat Lee", "the customer")
            .option("--address", "12 Harbor Street, Springfield", "where an order goes")
            .option("--card", "card-good", "card-expired and card-empty are declined")
            .option("--queue", Shared.GENERAL, "the general task queue: " + Shared.PYTHON_GENERAL + " is Python's")
            .parse(options.toArray(new String[0]));
    if (chosen == null) {
      System.err.println("error: the following arguments are required: process");
      System.exit(2);
    }
    if (!PROCESSES.contains(chosen)) {
      String choices = "'" + String.join("', '", PROCESSES) + "'";
      System.err.println("error: argument process: invalid choice: '" + chosen + "' (choose from " + choices + ")");
      System.exit(2);
    }
    Object process;
    if (chosen.equals("order")) {
      SalesOrder order = laptops(newId("sale"), 2);
      order.address = args.text("--address");
      order.card = args.text("--card");
      process = order;
    } else if (chosen.equals("customer")) {
      process = new Application(newId("customer"), args.text("--name"));
    } else {
      Subscription subscription = new Subscription(newId("subscription"), args.text("--name"));
      subscription.card = args.text("--card");
      process = subscription;
    }
    WorkflowClient client = Connect.connect();
    WorkflowStub started = start(client, process, args.text("--queue"));
    String id = started.getExecution().getWorkflowId();
    System.out.println("started " + id + ": " + Connect.workflowUrl(client.getOptions().getNamespace(), id));
    System.exit(0);
  }
}
