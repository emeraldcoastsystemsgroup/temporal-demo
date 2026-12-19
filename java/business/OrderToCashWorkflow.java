/*
 * The name of the order-to-cash workflow, what a client may send it and ask it, and its result: those of
 * `business/order_to_cash.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import blocks.TakesMessages;
import business.Shared.SalesOrder;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * One order, from the warehouse to the books.
 *
 * <p>The carrier says that the parcel has arrived through the shared signal {@code message} (from {@code
 * TakesMessages}). The
 * query {@code stage} reads where the order is without changing anything.
 */
@WorkflowInterface
public interface OrderToCashWorkflow extends TakesMessages {
  /**
   * Carry the order through, or take it back.
   *
   * @param order What was ordered, and by whom.
   * @return How the order ended.
   */
  @WorkflowMethod(name = "OrderToCashWorkflow")
  OrderResult run(SalesOrder order);

  /**
   * Where the order is now, in words.
   *
   * @return The stage.
   */
  @QueryMethod(name = "stage")
  String stage();

  /** How an order ended: completed or cancelled, with the references other systems gave it. */
  final class OrderResult {
    /** The order's id. */
    public String orderId;

    /** {@code completed} or {@code cancelled}. */
    public String state;

    /** The price of all lines, in dollars. */
    public double total;

    /** Why it was cancelled, in the words of the system that refused. Empty for a completed order. */
    public String reason = "";

    /** The carrier's tracking number. Empty for a cancelled order. */
    public String tracking = "";

    /** The number of the invoice in the finance system. Empty for a cancelled order. */
    public String invoice = "";

    /** Make an empty result, for the converter to fill. */
    public OrderResult() {}

    /**
     * Make a result.
     *
     * @param orderId The order's id.
     * @param state {@code completed} or {@code cancelled}.
     * @param total The price of all lines, in dollars.
     * @param reason Why it was cancelled, or empty.
     * @param tracking The carrier's tracking number, or empty.
     * @param invoice The invoice's number, or empty.
     */
    public OrderResult(String orderId, String state, double total, String reason, String tracking, String invoice) {
      this.orderId = orderId;
      this.state = state;
      this.total = total;
      this.reason = reason;
      this.tracking = tracking;
      this.invoice = invoice;
    }
  }
}
