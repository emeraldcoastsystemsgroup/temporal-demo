/*
 * The order workflow's name, and the names of what a client may send it and ask it: those of `tour/workflows.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tour;

import blocks.AsksAPerson;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import tour.Shared.Order;

/**
 * Charge, reserve, wait for approval if the order is large, ship, send a receipt; undo on a "no" or a cancel.
 *
 * <p>A person decides through the shared {@code decide} update (from {@code AsksAPerson}), or through the
 * {@code approve} and {@code reject}
 * signals. A signal is about the whole order, so one that comes before the order asks is kept and answers the
 * question when it opens. The query {@code status} reads where the order is without changing anything.
 */
@WorkflowInterface
public interface OrderWorkflow extends AsksAPerson {
  /**
   * Run the order to the end and return a one-line outcome. A cancelled order is taken back first.
   *
   * @param order What was ordered, and by whom.
   * @return How the order ended, in one line.
   */
  @WorkflowMethod(name = "OrderWorkflow")
  String run(Order order);

  /** Accept a person's approval (the command-line route; the screen uses {@code decide}). */
  @SignalMethod(name = "approve")
  void approve();

  /**
   * Accept a person's rejection, with a reason.
   *
   * @param reason Why the order was rejected.
   */
  @SignalMethod(name = "reject")
  void reject(String reason);

  /**
   * Where the order is now, in words. Answered by a worker from the workflow's state.
   *
   * @return The status.
   */
  @QueryMethod(name = "status")
  String status();
}
