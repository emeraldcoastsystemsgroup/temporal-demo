/*
 * Start one purchase request. `purchase/start.py` in Java.
 *
 *     ./bin/java purchase.Start                       3 items at $150: under the limit, approved by policy
 *     ./bin/java purchase.Start --unit-price 600      over the limit: waits for a manager
 *
 * Decide a waiting request from the command line:
 *
 *     bin/temporal workflow update execute --workflow-id <id> --name decide --input '"approve"'
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package purchase;

import blocks.Args;
import blocks.Connect;
import blocks.Numbers;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import purchase.Shared.LineItem;
import purchase.Shared.PurchaseRequest;

/** The program that starts a purchase request. */
public final class Start {
  /** Item names for generated requests. */
  public static final List<String> SKUS =
      Collections.unmodifiableList(
          Arrays.asList("LAPTOP-14", "DOCK-USB-C", "MONITOR-27", "HEADSET", "KEYBOARD", "MOUSE"));

  private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HHmmss");

  private Start() {}

  /**
   * Make a request with lines of quantity 1 and an id that is not used yet.
   *
   * @param items How many lines the request has.
   * @param unitPrice The price of each line in dollars.
   * @param requester Who asks for the items.
   * @return The request, with an id that is not used yet.
   */
  public static PurchaseRequest makeRequest(int items, double unitPrice, String requester) {
    List<LineItem> lines = new ArrayList<>();
    for (int number = 0; number < items; number++) {
      lines.add(new LineItem(SKUS.get(number % SKUS.size()), 1, unitPrice));
    }
    return new PurchaseRequest("purchase-" + LocalTime.now().format(CLOCK), requester, lines);
  }

  /**
   * Start the workflow; the request id is the workflow id.
   *
   * @param client The connection to Temporal.
   * @param request The request to start.
   * @param taskQueue The queue it is started on: {@code Shared.TASK_QUEUE} for Java's workers,
   * {@code Shared.PYTHON_TASK_QUEUE}
   *     for Python's.
   * @return The started workflow.
   */
  public static PurchaseWorkflow startRequest(WorkflowClient client, PurchaseRequest request, String taskQueue) {
    WorkflowOptions options =
        WorkflowOptions.newBuilder().setWorkflowId(request.requestId).setTaskQueue(taskQueue).build();
    PurchaseWorkflow workflow = client.newWorkflowStub(PurchaseWorkflow.class, options);
    WorkflowClient.start(workflow::run, request);
    return workflow;
  }

  /**
   * Start one request from the command line and print its link.
   *
   * @param line The command line.
   */
  public static void main(String[] line) {
    Args args =
        new Args("Start one purchase request.")
            .option("--items", "3", "how many lines the request has")
            .option("--unit-price", "150.0", "the price of each line in dollars")
            .option("--queue", Shared.TASK_QUEUE, "the task queue: " + Shared.PYTHON_TASK_QUEUE + " is Python's")
            .parse(line);
    int items = args.whole("--items");
    double unitPrice = args.number("--unit-price");

    WorkflowClient client = Connect.connect();
    PurchaseRequest request = makeRequest(items, unitPrice, "pat@example.com");
    startRequest(client, request, args.text("--queue"));
    System.out.println("started " + request.requestId + ": " + items + " items at $" + Numbers.money(unitPrice));
    System.out.println("  see it: " + Connect.workflowUrl(client.getOptions().getNamespace(), request.requestId));
    System.exit(0);
  }
}
