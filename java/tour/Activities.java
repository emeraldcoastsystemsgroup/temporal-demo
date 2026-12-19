/*
 * The names of an order's steps: the activities of `tour/activities.py`, under the names Python gives them.
 *
 * The workflow calls a step through this interface; `ActivitiesImpl` is what a Java worker runs for it. Because the
 * names are Python's, a Python worker's steps answer a Java workflow, and these answer a Python workflow.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tour;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import tour.Shared.Order;

/**
 * The steps of an order that touch the outside world.
 *
 * <p>A step that returns nothing is declared {@code Void}, not {@code void}, and returns null. Python records one
 * empty value for
 * such a step. A Java {@code void} records none at all, which the Python SDK does not take from every Temporal
 * Service; with
 * {@code Void} both languages write the same history.
 */
@ActivityInterface
public interface Activities {
  /**
   * Charge the customer's card once, however many times this step runs.
   *
   * @param order The order to charge.
   * @return The charge's id.
   */
  @ActivityMethod(name = "charge_card")
  String chargeCard(Order order);

  /**
   * Reserve the item in the warehouse.
   *
   * @param order The order whose item is reserved.
   * @return The reservation's id.
   */
  @ActivityMethod(name = "reserve_stock")
  String reserveStock(Order order);

  /**
   * Book the carrier's pickup and return a tracking number.
   *
   * @param order The order to ship.
   * @return The tracking number.
   */
  @ActivityMethod(name = "ship_order")
  String shipOrder(Order order);

  /**
   * Email the customer a receipt with the tracking number.
   *
   * @param order The order the receipt is for.
   * @param tracking The tracking number.
   * @return Nothing: see the note on {@code Void} above.
   */
  @ActivityMethod(name = "send_receipt")
  Void sendReceipt(Order order, String tracking);

  /**
   * Undo reserveStock: give the item back. Used when an order is rejected, times out or is cancelled.
   *
   * @param order The order whose item goes back.
   * @return Nothing.
   */
  @ActivityMethod(name = "release_stock")
  Void releaseStock(Order order);

  /**
   * Undo chargeCard: refund the customer once, however many times this step runs.
   *
   * @param order The order to refund.
   * @return Nothing.
   */
  @ActivityMethod(name = "refund_card")
  Void refundCard(Order order);
}
