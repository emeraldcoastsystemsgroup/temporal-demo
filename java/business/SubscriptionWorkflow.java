/*
 * The name of the subscription workflow, what a client may send it and ask it, and its result: those of
 * `business/subscription.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import business.Shared.Subscription;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.UpdateMethod;
import io.temporal.workflow.UpdateValidatorMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * One customer's plan, billed every month until it ends.
 *
 * <p>While it runs, people change it with updates: {@code change_plan}, {@code change_card} and {@code cancel}. Once it
 * is cancelled or
 * ending, a new plan is refused, and it ends only when every update it accepted has finished.
 */
@WorkflowInterface
public interface SubscriptionWorkflow {
  /**
   * Bill month after month.
   *
   * @param subscription The plan, the card and the length of a month.
   * @return How many months were paid, and how it ended.
   */
  @WorkflowMethod(name = "SubscriptionWorkflow")
  SubscriptionResult run(Subscription subscription);

  /**
   * Move to another plan. The next month costs its price.
   *
   * @param plan The new plan's name.
   * @return A confirmation for the caller.
   */
  @UpdateMethod(name = "change_plan")
  String changePlan(String plan);

  /**
   * Refuse a plan that does not exist, or any plan once the subscription ends; nothing reaches the history.
   *
   * @param plan The plan's name.
   */
  @UpdateValidatorMethod(updateName = "change_plan")
  void planExists(String plan);

  /**
   * Pay with another card from now on. A declined month is tried again at once.
   *
   * @param card The new card.
   * @return A confirmation for the caller.
   */
  @UpdateMethod(name = "change_card")
  String changeCard(String card);

  /**
   * End the subscription.
   *
   * @return A confirmation for the caller.
   */
  @UpdateMethod(name = "cancel")
  String cancel();

  /**
   * Where the subscription is now, in words.
   *
   * @return The stage, the plan and the money collected.
   */
  @QueryMethod(name = "stage")
  String stage();

  /** How a subscription ended: cancelled or suspended, the months it ran and the money collected. */
  final class SubscriptionResult {
    /** The subscription's id. */
    public String subscriptionId;

    /** {@code cancelled} or {@code suspended}. */
    public String state;

    /** How many months began. */
    public int months;

    /** The money that came in, in dollars. */
    public double collected;

    /** Make an empty result, for the converter to fill. */
    public SubscriptionResult() {}

    /**
     * Make a result.
     *
     * @param subscriptionId The subscription's id.
     * @param state {@code cancelled} or {@code suspended}.
     * @param months How many months began.
     * @param collected The money that came in, in dollars.
     */
    public SubscriptionResult(String subscriptionId, String state, int months, double collected) {
      this.subscriptionId = subscriptionId;
      this.state = state;
      this.months = months;
      this.collected = collected;
    }
  }
}
