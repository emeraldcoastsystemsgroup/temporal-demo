/*
 * The live order's name in Temporal, and what a client may ask it and send it: those of `live/order.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import blocks.AsksAPerson;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import tour.Shared.Order;

/** An order: charge, reserve, ask a person if it is large, ship, send the receipt. */
@WorkflowInterface
public interface LiveOrderWorkflow extends AsksAPerson {
  /**
   * Run one order from the first step to the last.
   *
   * @param order What was ordered, and by whom.
   * @return How the order ended, in one line.
   */
  @WorkflowMethod(name = "LiveOrderWorkflow")
  String run(Order order);
}
