/*
 * The steps of a purchase request that touch the outside world. Each one is safe to repeat. `purchase/activities.py`
 * in Java.
 *
 * Nothing here calls a real inventory, approvals or ordering system. A step waits about `stepSeconds`, heartbeating
 * while it does, and prints one line in the worker's terminal. The pretend supplier is a file that counts how often it
 * was asked about each order; the Python workers count in the same file.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package purchase;

import blocks.Numbers;
import blocks.Store;
import blocks.Work;
import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInfo;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.TreeMap;
import java.util.zip.CRC32;
import purchase.Shared.LineItem;
import purchase.Shared.PurchaseRequest;

/** What a Java worker on the purchases task queue runs for each step. */
public final class ActivitiesImpl implements Activities {
  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  /** Print one line in the worker's console with the request and the step's attempt. */
  private static void say(String text) {
    ActivityInfo info = Activity.getExecutionContext().getInfo();
    String again = info.getAttempt() > 1 ? "  (attempt " + info.getAttempt() + ")" : "";
    System.out.println(String.format("%s  %-20s %s%s", info.getWorkflowId(), info.getActivityType(), text, again));
  }

  @Override
  public Map<String, Object> checkItem(LineItem item, double stepSeconds) {
    Work.work(stepSeconds);
    double lineTotal = Shared.cents(item.quantity * item.unitPrice);
    String priced = item.quantity + " x $" + Numbers.money(item.unitPrice) + " = $" + Numbers.money(lineTotal);
    say(item.sku + ": " + priced + ", in stock");
    // The fields go in the order of their names, the order in which Python's converter writes a record.
    Map<String, Object> line = new TreeMap<>();
    line.put("sku", item.sku);
    line.put("quantity", item.quantity);
    line.put("line_total", lineTotal);
    line.put("in_stock", true);
    return line;
  }

  @Override
  public String recordAutoApproval(PurchaseRequest request, double total) {
    Work.work(request.stepSeconds);
    String limit = Numbers.fixed(Shared.AUTO_APPROVE_LIMIT, 0, true);
    say("$" + Numbers.money(total) + " is under $" + limit + ": approved by policy");
    return "approved by policy";
  }

  @Override
  public String placeOrder(PurchaseRequest request, double total) {
    Work.work(request.stepSeconds);
    CRC32 sum = new CRC32();
    sum.update(request.requestId.getBytes(StandardCharsets.UTF_8));
    String purchaseOrder = String.format("PO-%05d", sum.getValue() % 100_000);
    say("sent " + purchaseOrder + " for $" + Numbers.money(total));
    return purchaseOrder;
  }

  @Override
  public String supplierStatus(String purchaseOrder, int checksNeeded) {
    int seen =
        Store.update(
            Shared.SUPPLIER,
            data -> {
              // Count this question.
              Object before = data.get(purchaseOrder);
              int asked = (before instanceof Number ? ((Number) before).intValue() : 0) + 1;
              data.put(purchaseOrder, asked);
              return asked;
            });
    String status = seen >= checksNeeded ? "confirmed" : "pending";
    say(purchaseOrder + ": " + status + " (check " + seen + ")");
    return status;
  }

  @Override
  public Void notifyRequester(PurchaseRequest request, String message) {
    say("emailed " + request.requester + ": " + message);
    return null;
  }
}
