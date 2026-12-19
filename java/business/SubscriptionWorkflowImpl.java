/*
 * A subscription: one workflow for each customer, for as long as the customer stays. `business/subscription.py` in
 * Java.
 *
 *     every month:  charge the card; declined? write to the customer and try again: three tries in all
 *                   post the invoice
 *                   wait a month, or until something changes
 *
 * While it runs, people change it with updates: `change_plan`, `change_card` and `cancel`. Once it is cancelled or
 * ending, a new plan is refused, and it ends only when every update it accepted has finished.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import blocks.Cancel;
import blocks.Human;
import blocks.Numbers;
import blocks.Policy;
import business.Shared.Subscription;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.TimerOptions;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInit;
import java.time.Duration;
import java.util.function.Supplier;

/** The subscription's process. */
public final class SubscriptionWorkflowImpl implements SubscriptionWorkflow {
  /** The subscription as the updates change it: the plan, the card, the months and the money so far. */
  private final Subscription subscription;

  private String stage = "starting";
  private boolean cancelled;
  private boolean ending;
  private boolean newCard;

  /**
   * Start at the first month. The subscription is there before the first update or query can arrive.
   *
   * @param subscription The plan, the card and the length of a month.
   */
  @WorkflowInit
  public SubscriptionWorkflowImpl(Subscription subscription) {
    this.subscription = subscription;
  }

  @Override
  public SubscriptionResult run(Subscription started) {
    try {
      return bill(); // with the copy that the updates below change, not the one given here
    } catch (RuntimeException error) {
      if (!Cancel.isCancel(error)) {
        throw error;
      }
      throw Cancel.cancelled(error); // a cancel that came through a step ends it as cancelled, not as failed
    }
  }

  /** Bill month after month, until the subscription is cancelled or a month stays unpaid. */
  private SubscriptionResult bill() {
    String id = subscription.subscriptionId;
    if (subscription.months == 0) {
      Steps.step(
          "Open the customer record", Activities.General.class, steps -> steps.openCustomer(id, subscription.name));
      Steps.step(
          "Switch the " + subscription.plan + " plan on",
          Activities.General.class,
          steps -> steps.setCustomer(id, subscription.plan));
    }
    while (!cancelled) {
      subscription.months += 1;
      if (!collect()) {
        return end();
      }
      stage = "month " + subscription.months + " is paid";
      Duration month = Policy.seconds(subscription.monthSeconds);
      waitFor(() -> cancelled, month, "Wait for month " + (subscription.months + 1));
      if (Workflow.getInfo().isContinueAsNewSuggested() && !cancelled) {
        Workflow.await(Workflow::isEveryHandlerFinished);
        Workflow.continueAsNew(subscription); // years of history start afresh, with the same subscription
      }
    }
    return end();
  }

  /** Charge this month's price and post the invoice. Returns whether the money came in. */
  private boolean collect() {
    String id = subscription.subscriptionId;
    for (int attempt = 1; attempt <= subscription.tries; attempt++) {
      stage = "charging month " + subscription.months;
      newCard = false;
      String reference = id + "/" + subscription.months;
      double price = Shared.PLANS.get(subscription.plan);
      try {
        String label =
            "Loop: month " + subscription.months + ", charge $" + Numbers.money(price)
                + (attempt > 1 ? ", try " + attempt : "");
        Steps.step(
            label, Activities.Payments.class, steps -> steps.chargeCard(id, reference, price, subscription.card));
      } catch (ActivityFailure error) {
        if (Cancel.isCancel(error)) {
          throw error;
        }
        stage = "month " + subscription.months + ": the card was declined";
        String text = "Your card was declined (" + Steps.reason(error) + "). Please give us another one.";
        Steps.step("Ask for another card", Activities.General.class, steps -> steps.tellCustomer(id, text));
        if (attempt < subscription.tries) {
          Duration grace = Policy.seconds(subscription.graceSeconds);
          waitFor(() -> newCard || cancelled, grace, "Wait for another card");
        }
        if (cancelled) {
          return false;
        }
        continue;
      }
      subscription.collected += price;
      Steps.step(
          "Post the invoice", Activities.Finance.class, steps -> steps.postDocument(id, reference, "invoice", price));
      return true;
    }
    return false;
  }

  /** Wait for something to happen, or for the time to pass. */
  private static void waitFor(Supplier<Boolean> until, Duration atMost, String summary) {
    Workflow.await(atMost, TimerOptions.newBuilder().setSummary(summary).build(), until);
  }

  /** Switch the plan off and say so, once every change that was accepted has finished. */
  private SubscriptionResult end() {
    ending = true;
    Workflow.await(Workflow::isEveryHandlerFinished);
    String id = subscription.subscriptionId;
    String state = cancelled ? "cancelled" : "suspended";
    String text = "Your plan is " + state + (cancelled ? "" : ": the card was declined");
    stage = state;
    Steps.step("Switch the plan off", Activities.General.class, steps -> steps.setCustomer(id, state));
    Steps.step("Tell the customer", Activities.General.class, steps -> steps.tellCustomer(id, text));
    return new SubscriptionResult(id, state, subscription.months, subscription.collected);
  }

  // ------------------------------------------------------------------------------------------------ changes

  @Override
  public String changePlan(String plan) {
    subscription.plan = plan;
    Steps.step(
        "Switch to the " + plan + " plan",
        Activities.General.class,
        steps -> steps.setCustomer(subscription.subscriptionId, plan));
    return plan + ", $" + Numbers.money(Shared.PLANS.get(plan)) + " from next month";
  }

  @Override
  public void planExists(String plan) {
    // The failure has the name of the error Python raises for a refused update.
    if (cancelled || ending) {
      throw ApplicationFailure.newFailure("the subscription is ending: its plan can no longer change", Human.REFUSED);
    }
    if (!Shared.PLANS.containsKey(plan)) {
      String plans = String.join(", ", Shared.PLANS.keySet());
      throw ApplicationFailure.newFailure(
          "there is no plan " + Shared.repr(plan) + "; choose one of " + plans, Human.REFUSED);
    }
  }

  @Override
  public String changeCard(String card) {
    subscription.card = card;
    newCard = true;
    return "the new card is used from now on";
  }

  @Override
  public String cancel() {
    cancelled = true;
    return "cancelled";
  }

  @Override
  public String stage() {
    return stage + "; " + subscription.plan + " plan, $" + Numbers.money(subscription.collected) + " collected";
  }
}
