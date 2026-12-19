/*
 * From an order to its invoice, across five systems. `business/order_to_cash.py` in Java.
 *
 *     reserve the stock      warehouse
 *     charge the card        payment provider, through the payments worker
 *     book the parcel        carrier
 *     wait for delivery      the carrier sends a message; if it does not come, ask
 *     post the invoice       finance system, through the finance worker
 *     tell the customer      mail
 *
 * If a system refuses, or somebody cancels the order, what the others have done is taken back, newest first. Once the
 * parcel is booked nothing is taken back any more.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import blocks.Cancel;
import blocks.Inbox;
import blocks.Numbers;
import blocks.Policy;
import blocks.Undo;
import business.Shared.SalesOrder;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.CanceledFailure;
import java.time.Duration;

/** The order's process. Its {@code Inbox} keeps the carrier's messages until the order asks for one. */
public final class OrderToCashWorkflowImpl implements OrderToCashWorkflow {
  private final Inbox inbox = new Inbox();
  private String stage = "received";

  /** Make the workflow. The worker makes one for each run it carries out. */
  public OrderToCashWorkflowImpl() {}

  @Override
  public OrderResult run(SalesOrder order) {
    try {
      return carryOut(order);
    } catch (RuntimeException error) {
      if (!Cancel.isCancel(error)) {
        throw error;
      }
      throw Cancel.cancelled(error); // a cancel that came through a step ends the order as cancelled, not as failed
    }
  }

  /** Reserve, charge and ship, or take back what was done; then wait for the parcel and post the invoice. */
  private OrderResult carryOut(SalesOrder order) {
    Undo undo = new Undo();
    String tracking;
    try {
      tracking = fulfil(order, undo);
    } catch (ActivityFailure | CanceledFailure error) {
      String why = Steps.reason(error);
      Runnable takeBack =
          () -> {
            stage = "taking back what was done";
            undo.run();
            String text = "Cancelled: " + why;
            Steps.step(
                "Tell the customer it is cancelled",
                Activities.General.class,
                steps -> steps.tellCustomer(order.orderId, text));
            stage = "cancelled";
          };
      if (Cancel.isCancel(error)) {
        // In Java a cancelled workflow can ask for nothing more, so the undo steps are asked for apart from the
        // cancel. In Python the cancel is spent once it was raised, and they run as any other step.
        Cancel.afterwards(takeBack);
        throw error;
      }
      takeBack.run();
      return new OrderResult(order.orderId, "cancelled", order.total(), why, "", "");
    }

    OrderResult[] ended = new OrderResult[1];
    Runnable rest = () -> ended[0] = deliverAndInvoice(order, tracking);
    if (Cancel.cancelRequested()) {
      // The cancel came while the parcel was booked, and did not stop it: too late, the order goes on. In Java what
      // is left is asked for apart from the cancel, and the SDK then ends the run as cancelled, where Python's run
      // ends as completed with its result: docs/LANGUAGES.md.
      Cancel.afterwards(rest);
    } else {
      rest.run();
    }
    return ended[0];
  }

  /** Reserve, charge and ship. Each step says how to undo it before it starts. Returns the tracking number. */
  private String fulfil(SalesOrder order, Undo undo) {
    stage = "reserving the stock";
    undo.add(
        () ->
            Steps.step(
                "Undo: put the stock back", Activities.General.class, steps -> steps.releaseStock(order.orderId)));
    Steps.step("Reserve the stock", Activities.General.class, steps -> steps.reserveStock(order.orderId, order.lines));

    stage = "charging the card";
    double total = order.total();
    undo.add(
        () -> Steps.step("Undo: refund the card", Activities.Payments.class, steps -> steps.refundCard(order.orderId)));
    Steps.step(
        "Charge the card, $" + Numbers.money(total),
        Activities.Payments.class,
        steps -> steps.chargeCard(order.orderId, order.orderId, total, order.card));

    stage = "booking the parcel";
    return Steps.stepOfNoReturn(
        "Book the parcel",
        Activities.General.class,
        steps -> steps.bookParcel(order.orderId, order.address, order.deliverySeconds));
  }

  /** Wait until the parcel has arrived, post the invoice and tell the customer. */
  private OrderResult deliverAndInvoice(SalesOrder order, String tracking) {
    stage = "on its way";
    delivered(order);
    stage = "posting the invoice";
    double total = order.total();
    String invoice =
        Steps.step(
            "Post the invoice, $" + Numbers.money(total),
            Activities.Finance.class,
            steps -> steps.postDocument(order.orderId, order.orderId, "invoice", total));
    String text = "Delivered. Invoice " + invoice;
    Steps.step(
        "Tell the customer it is done", Activities.General.class, steps -> steps.tellCustomer(order.orderId, text));
    stage = "completed";
    return new OrderResult(order.orderId, "completed", total, "", tracking, invoice);
  }

  /** Wait until the parcel has arrived: by the carrier's message, or by asking when it does not come. */
  private void delivered(SalesOrder order) {
    Duration patience = Policy.seconds(order.messageSeconds);
    while (inbox.receive("delivered", patience, "Wait for the carrier's message") == null) {
      String state =
          Steps.step("No message: ask the carrier", Activities.General.class, steps -> steps.findParcel(order.orderId));
      if (state.equals("delivered")) {
        return;
      }
    }
  }

  @Override
  public void message(Inbox.Message message) {
    inbox.keep(message);
  }

  @Override
  public String stage() {
    return stage;
  }
}
