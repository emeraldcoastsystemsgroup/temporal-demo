/*
 * An order, as code: `live/order.py` in Java. `Where.CodeLine` says which line of this file an order stands on.
 *
 * Change it, build it, and start a worker with the new code while an order runs: the order carries on.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import blocks.Cancel;
import blocks.HumanTask;
import blocks.Policy;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.function.Supplier;
import tour.Activities;
import tour.Shared.Order;

/** An order: charge, reserve, ask a person if it is large, ship, send the receipt. */
public final class LiveOrderWorkflowImpl extends HumanTask implements LiveOrderWorkflow {
  /** Orders above this many dollars wait for a person. */
  private static final double APPROVAL_ABOVE = 1_000;

  /** What that person can answer. */
  private static final List<String> CHOICES = Arrays.asList("approve", "reject");

  /** How long that person has to answer. */
  private static final Duration LIMIT = Duration.ofMinutes(2);

  /** Whether a cancel came while a step ran and did not stop it. It is used up then, as it is in Python. */
  private boolean cancelUsedUp;

  /** Make the workflow. The worker makes one for each run it carries out. */
  public LiveOrderWorkflowImpl() {}

  @Override
  public String run(Order order) {
    String tracking;
    try {
      go(() -> step("Charge card").chargeCard(order));
      go(() -> step("Reserve stock").reserveStock(order));
      Cancel.stopIfCancelled();

      if (order.amount > APPROVAL_ABOVE) {
        String answer = human.ask("Approve this order?", CHOICES, LIMIT, "reject");
        if (answer.equals("reject")) {
          giveBack(order);
          return "cancelled, and the money went back";
        }
      }

      tracking = go(() -> step("Ship").shipOrder(order));
    } catch (RuntimeException error) {
      if (!Cancel.isCancel(error)) {
        throw error;
      }
      Cancel.afterwards(() -> giveBack(order)); // somebody cancelled the order: take back what it did
      throw Cancel.cancelled(error);
    }

    try {
      go(() -> step("Send receipt").sendReceipt(order, tracking));
    } catch (RuntimeException error) {
      throw Cancel.isCancel(error) ? Cancel.cancelled(error) : error;
    }
    return "shipped, tracking " + tracking;
  }

  /**
   * Release the stock and refund the card. Both are safe to repeat, and to do for a step that never ran.
   *
   * @param order The order to take back.
   */
  private void giveBack(Order order) {
    go(() -> step("Release stock").releaseStock(order));
    go(() -> step("Refund card").refundCard(order));
  }

  /**
   * Give a step its timeouts, its retries and its label: try again after 1, 2, 4, 8 and then every 10 seconds.
   *
   * <p>On a cancel the order waits until the step has stopped, so it knows what it has to take back.
   *
   * @param summary The step's label.
   */
  private static Activities step(String summary) {
    return Workflow.newActivityStub(
        Activities.class,
        Policy.stepOptions(Shared.STEP_SECONDS, summary).setCancellationType(Cancel.WAIT_FOR_THE_STEP).build());
  }

  /**
   * Run a step, and return what it returned.
   *
   * <p>A cancel reaches a Python workflow once: a step that finishes although a cancel was asked for uses the cancel
   * up, and the steps after it run as usual. In Java a cancelled workflow can ask for nothing more. So from such a
   * step on, the steps are asked for apart from the cancel, and the order goes the way it goes in Python.
   */
  private <T> T go(Supplier<T> call) {
    if (!cancelUsedUp) {
      T result = call.get();
      cancelUsedUp = Cancel.cancelRequested();
      return result;
    }
    Object[] result = new Object[1];
    Cancel.afterwards(() -> result[0] = call.get());
    @SuppressWarnings("unchecked")
    T returned = (T) result[0];
    return returned;
  }
}
