/*
 * Start one order and, unless told not to, wait for its result. `tour/start.py` in Java.
 *
 *     ./bin/java tour.Start                   a $50 order
 *     ./bin/java tour.Start --amount 5000     a big order: it waits for approval
 *     ./bin/java tour.Start --no-wait         start it and return at once
 *
 * Starting a workflow only records "this should run" in the Temporal Service; a worker does the work. Ctrl-C here
 * stops this program, not the order.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tour;

import blocks.Args;
import blocks.Connect;
import blocks.Numbers;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import tour.Shared.Order;

/** The program that starts an order. */
public final class Start {
  private Start() {}

  /**
   * Start the order workflow. The order id is the workflow id: the customer's own business key.
   *
   * <p>Starting the same id again while the first run is still open fails, so a double-click cannot place an order
   * twice.
   *
   * @param client The connection to Temporal.
   * @param order The order to start.
   * @param taskQueue The queue it is started on: {@code Shared.TASK_QUEUE} for Java's workers,
   * {@code Shared.PYTHON_TASK_QUEUE}
   *     for Python's.
   * @return The started workflow.
   */
  public static OrderWorkflow startOrder(WorkflowClient client, Order order, String taskQueue) {
    WorkflowOptions options = WorkflowOptions.newBuilder().setWorkflowId(order.orderId).setTaskQueue(taskQueue).build();
    OrderWorkflow workflow = client.newWorkflowStub(OrderWorkflow.class, options);
    WorkflowClient.start(workflow::run, order);
    return workflow;
  }

  /**
   * Start one order from the command line and print its link and, by default, its result.
   *
   * @param line The command line.
   */
  public static void main(String[] line) {
    Args args =
        new Args("Start one order.")
            .option("--amount", "50.0", "the order's total in dollars")
            .option("--customer", "pat@example.com", "where the receipt goes")
            .option("--id", null, "the workflow id (default: order-<next number>)")
            .option("--step-seconds", "5.0", "how long each pretend API call takes")
            .option("--approval-timeout", "120", "seconds to wait for approval")
            .option("--queue", Shared.TASK_QUEUE, "the task queue: " + Shared.PYTHON_TASK_QUEUE + " is Python's")
            .flag("--no-wait", "start it and return at once")
            .parse(line);
    String id = args.given("--id") ? args.text("--id") : Shared.nextOrderId();
    Order order = new Order(id, args.text("--customer"), args.number("--amount"));
    order.stepSeconds = args.number("--step-seconds");
    order.approvalTimeoutSeconds = args.whole("--approval-timeout");

    WorkflowClient client = Connect.connect();
    OrderWorkflow workflow = startOrder(client, order, args.text("--queue"));
    System.out.println("started " + order.orderId + " for $" + Numbers.money(order.amount));
    System.out.println("  see it: " + Connect.workflowUrl(client.getOptions().getNamespace(), order.orderId));
    if (args.given("--no-wait")) {
      System.exit(0);
    }
    System.out.println("waiting for the result...");
    System.out.println("result: " + WorkflowStub.fromTyped(workflow).getResult(String.class));
    System.exit(0);
  }
}
