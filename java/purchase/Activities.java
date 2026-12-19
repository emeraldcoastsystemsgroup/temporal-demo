/*
 * The names of a purchase request's steps: the activities of `purchase/activities.py`, under the names Python gives
 * them.
 *
 * The workflow calls a step through this interface; `ActivitiesImpl` is what a Java worker runs for it. Because the
 * names are Python's, a Python worker's steps answer a Java workflow, and these answer a Python workflow.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package purchase;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import java.util.Map;
import purchase.Shared.LineItem;
import purchase.Shared.PurchaseRequest;

/** The steps of a purchase request that touch the outside world. Each one is safe to repeat. */
@ActivityInterface
public interface Activities {
  /**
   * Check one line against inventory and price it.
   *
   * @param item The line of the request to check.
   * @param stepSeconds How long the check takes in this demonstration.
   * @return The line, with its total and whether it is in stock: {@code sku}, {@code quantity}, {@code line_total},
   * {@code in_stock}.
   */
  @ActivityMethod(name = "check_item")
  Map<String, Object> checkItem(LineItem item, double stepSeconds);

  /**
   * Write the approval to the approvals system for a request under the limit.
   *
   * @param request The request that was approved.
   * @param total Its total in dollars.
   * @return Who approved it, in words.
   */
  @ActivityMethod(name = "record_auto_approval")
  String recordAutoApproval(PurchaseRequest request, double total);

  /**
   * Send the purchase order to the supplier. The request id makes the order number, so a retry is a duplicate.
   *
   * @param request The approved request.
   * @param total Its total in dollars.
   * @return The purchase order's number.
   */
  @ActivityMethod(name = "place_order")
  String placeOrder(PurchaseRequest request, double total);

  /**
   * Ask the supplier whether it has confirmed the order: "pending" until it has been asked enough times.
   *
   * @param purchaseOrder The purchase order's number.
   * @param checksNeeded After how many questions this pretend supplier confirms.
   * @return {@code pending} or {@code confirmed}.
   */
  @ActivityMethod(name = "supplier_status")
  String supplierStatus(String purchaseOrder, int checksNeeded);

  /**
   * Tell the requester what happened. Temporal knows the step as {@code notify}, as in Python; the method has a longer
   * name because every Java object has a {@code notify} of its own.
   *
   * @param request The request the message is about.
   * @param message What happened to it.
   * @return Nothing. It is {@code Void} and not {@code void}, so that one empty value is recorded, as Python records
   * one.
   */
  @ActivityMethod(name = "notify")
  Void notifyRequester(PurchaseRequest request, String message);
}
