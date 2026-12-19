/*
 * The order workflow: the business process, written as ordinary code. `tour/workflows.py` in Java.
 *
 * `run` is the whole order process, top to bottom. Temporal records the result of every step in the workflow's event
 * history. If the worker running it dies, another worker reads the history, replays this code up to the point it had
 * reached (without running finished steps again), and carries on. That is durable execution.
 *
 * The one rule: workflow code must be deterministic, so a replay takes the same path. No clock, no random numbers, no
 * threads, no network or file access here: anything like that goes in an activity.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tour;

import blocks.Cancel;
import blocks.HumanTask;
import blocks.Numbers;
import blocks.Policy;
import io.temporal.activity.ActivityOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import tour.Shared.Order;

/**
 * The order's process. {@code HumanTask} gives it the question for a person, and the {@code decide} update that answers
 * it.
 */
public final class OrderWorkflowImpl extends HumanTask implements OrderWorkflow {
  private String status = "received";
  private String reason = "";
  private String signalled;

  /** The steps that began and are not taken back: {@code charge}, then {@code reserve}. */
  private final List<String> begun = new ArrayList<>();

  /** Make the workflow. The worker makes one for each run it carries out. */
  public OrderWorkflowImpl() {}

  @Override
  public String run(Order order) {
    try {
      return carryOut(order);
    } catch (RuntimeException error) {
      if (!Cancel.isCancel(error)) {
        throw error;
      }
      Cancel.afterwards(() -> undo(order, "the order was cancelled"));
      throw Cancel.cancelled(error);
    }
  }

  /** Charge, reserve, ask if the order is large, ship and send the receipt. */
  private String carryOut(Order order) {
    String amount = "$" + Numbers.money(order.amount);

    status = "charging the card";
    begun.add("charge"); // noted before it starts: a cancel may cut it off midway
    steps(order, "Charge " + amount, true).chargeCard(order);
    Cancel.stopIfCancelled();
    status = "reserving stock";
    begun.add("reserve");
    steps(order, "Reserve stock", true).reserveStock(order);
    Cancel.stopIfCancelled();

    if (order.amount >= Shared.APPROVAL_THRESHOLD) {
      status = "waiting for approval";
      String decision = signalled;
      if (decision == null) {
        decision =
            human.ask(
                "Approve order " + order.orderId + " for " + amount + "?",
                Arrays.asList("approve", "reject"),
                Duration.ofSeconds(order.approvalTimeoutSeconds),
                "timed out");
      }
      if (!decision.equals("approve")) {
        String why =
            decision.equals("timed out")
                ? "nobody approved in time"
                : "rejected (" + (reason.isEmpty() ? "by a person" : reason) + ")";
        undo(order, why);
        return "order " + order.orderId + " cancelled: " + why;
      }
    }

    status = "shipping";
    String tracking = steps(order, "Ship", true).shipOrder(order);
    begun.clear(); // it is on its way: a cancel that comes this late takes nothing back
    status = "sending the receipt";
    Runnable receipt = () -> steps(order, "Receipt, tracking " + tracking, false).sendReceipt(order, tracking);
    if (Cancel.cancelRequested()) {
      // The cancel came while the parcel was booked, and did not stop it. In Java a cancelled workflow can ask for
      // nothing more, so the receipt is asked for apart from the cancel; in Python the cancel is spent by now.
      // Java's SDK then ends this run as cancelled, where the run in Python ends as completed: docs/LANGUAGES.md.
      Cancel.afterwards(receipt);
    } else {
      receipt.run();
    }
    status = "completed";
    return "order " + order.orderId + " shipped, tracking " + tracking;
  }

  /** Take back every step that began, newest first (the saga pattern). Each undo is safe to repeat. */
  private void undo(Order order, String why) {
    status = "cancelling";
    while (!begun.isEmpty()) {
      if (begun.get(begun.size() - 1).equals("reserve")) {
        steps(order, "Undo: release stock", false).releaseStock(order);
      } else {
        steps(order, "Undo: refund $" + Numbers.money(order.amount), false).refundCard(order);
      }
      // only once it is undone: a cancel in the middle of an undo leaves it for the next try
      begun.remove(begun.size() - 1);
    }
    status = "cancelled: " + why;
  }

  /**
   * Make the order's steps with the label one of them gets in the history.
   *
   * @param order The order, for how long a step may take.
   * @param summary The step's label.
   * @param waitOnCancel Whether a cancel waits until the step has stopped, so what takes it back comes after it.
   */
  private static Activities steps(Order order, String summary, boolean waitOnCancel) {
    ActivityOptions.Builder options = Policy.stepOptions(order.stepSeconds, summary);
    if (waitOnCancel) {
      options.setCancellationType(Cancel.WAIT_FOR_THE_STEP);
    }
    return Workflow.newActivityStub(Activities.class, options.build());
  }

  /** Take a person's decision from a signal: now if the order is asking, otherwise when it asks. */
  private void signal(String choice) {
    if (!human.asking() && signalled == null) {
      signalled = choice;
    }
    human.record(choice);
  }

  @Override
  public void approve() {
    signal("approve");
  }

  @Override
  public void reject(String reason) {
    this.reason = reason;
    signal("reject");
  }

  @Override
  public String status() {
    return status;
  }
}
