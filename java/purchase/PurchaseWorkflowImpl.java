/*
 * The purchase request workflow: a loop, a branch and a pause for a person, as plain code. `purchase/workflows.py`
 * in Java.
 *
 * Each construct is ordinary Java. Temporal makes it durable: the loop's progress, the branch taken and the wait for
 * a person are all in the event history, so a crash anywhere resumes at the same point.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package purchase;

import blocks.HumanTask;
import blocks.Numbers;
import blocks.Policy;
import io.temporal.workflow.TimerOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
import purchase.Shared.LineItem;
import purchase.Shared.PurchaseRequest;

/**
 * The request's process. {@code HumanTask} gives it the question for a manager, and the {@code decide} update that
 * answers it.
 */
public final class PurchaseWorkflowImpl extends HumanTask implements PurchaseWorkflow {
  /** The wait between two supplier checks. A durable timer: no worker is busy while it runs. */
  public static final Duration SUPPLIER_CHECK_EVERY = Duration.ofSeconds(2);

  private String stage = "received";

  /** Make the workflow. The worker makes one for each run it carries out. */
  public PurchaseWorkflowImpl() {}

  @Override
  public Map<String, Object> run(PurchaseRequest request) {
    double seconds = request.stepSeconds;
    double total = checkItems(request);
    String decision = approval(request, total);

    // The fields go in the order of their names, the order in which Python's converter writes a record.
    Map<String, Object> outcome = new TreeMap<>();
    outcome.put("request", request.requestId);
    outcome.put("total", total);
    outcome.put("decision", decision);
    if (!decision.equals("approve")) {
      stage = "rejected";
      Policy.steps(Activities.class, seconds, "Tell the requester: rejected")
          .notifyRequester(request, "request for $" + Numbers.money(total) + " rejected");
      return outcome;
    }

    stage = "ordering";
    String purchaseOrder =
        Policy.steps(Activities.class, seconds, "Order $" + Numbers.money(total) + " from the supplier")
            .placeOrder(request, total);
    int checks = waitForSupplier(request, purchaseOrder);

    stage = "completed";
    Policy.steps(Activities.class, seconds, "Tell the requester: ordered")
        .notifyRequester(request, purchaseOrder + " confirmed by the supplier");
    outcome.put("po", purchaseOrder);
    outcome.put("supplier_checks", checks);
    return outcome;
  }

  /**
   * Check every line. This is the first loop, "for each", with one recorded step for each line.
   *
   * @param request The request.
   * @return What all lines cost together.
   */
  private double checkItems(PurchaseRequest request) {
    int count = request.items.size();
    double total = 0.0;
    for (int number = 1; number <= count; number++) {
      LineItem item = request.items.get(number - 1);
      stage = "checking item " + number + " of " + count;
      String summary = "Loop: check item " + number + " of " + count + " (" + item.sku + ")";
      Map<String, Object> line =
          Policy.steps(Activities.class, request.stepSeconds, summary).checkItem(item, request.stepSeconds);
      total += ((Number) line.get("line_total")).doubleValue();
    }
    return Shared.cents(total);
  }

  /**
   * Decide. This is the branch: policy approves small requests, and a person decides about large ones.
   *
   * @param request The request.
   * @param total What it costs.
   * @return {@code approve} or {@code reject}.
   */
  private String approval(PurchaseRequest request, double total) {
    String amount = "$" + Numbers.money(total);
    String limit = "$" + Numbers.fixed(Shared.AUTO_APPROVE_LIMIT, 0, true);
    if (total < Shared.AUTO_APPROVE_LIMIT) {
      String summary = "Branch: " + amount + " under " + limit + ", approve by policy";
      stage = "approving by policy";
      Policy.steps(Activities.class, request.stepSeconds, summary).recordAutoApproval(request, total);
      return "approve";
    }
    // The pause: wait for a person, for as long as the request allows.
    stage = "waiting for a manager";
    return human.ask(
        "Branch: " + amount + " is at or over the " + limit + " limit. "
            + "Approve " + request.requestId + " for " + request.requester + "?",
        Arrays.asList("approve", "reject"),
        Duration.ofSeconds(request.approvalTimeoutSeconds),
        "reject");
  }

  /**
   * Ask the supplier, wait, and ask again until it confirms. This is the second loop, "until".
   *
   * @param request The request.
   * @param purchaseOrder The number of the order.
   * @return How many checks it took.
   */
  private int waitForSupplier(PurchaseRequest request, String purchaseOrder) {
    int checks = 0;
    while (true) {
      checks += 1;
      stage = "supplier check " + checks;
      String status =
          Policy.steps(Activities.class, request.stepSeconds, "Loop: supplier check " + checks)
              .supplierStatus(purchaseOrder, request.supplierChecksNeeded);
      if (status.equals("confirmed")) {
        return checks;
      }
      String summary = "Wait before supplier check " + (checks + 1);
      Workflow.sleep(SUPPLIER_CHECK_EVERY, TimerOptions.newBuilder().setSummary(summary).build());
    }
  }

  @Override
  public String stage() {
    return stage;
  }
}
