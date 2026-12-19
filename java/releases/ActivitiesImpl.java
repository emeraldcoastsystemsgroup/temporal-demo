/*
 * The steps of an invoice that touch the outside world: `releases/activities.py` in Java.
 *
 * Nothing here sends a real invoice. Each step waits `stepSeconds`, heartbeating, and prints one line in the worker's
 * terminal, so you can watch which version's worker does what.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package releases;

import blocks.Numbers;
import blocks.Work;
import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInfo;
import releases.Shared.Invoice;

/** What a Java worker on the invoices task queue runs for each step. */
public final class ActivitiesImpl implements Activities {
  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  /** Print one line on the worker's console, with the invoice and the step. */
  private static void say(String text) {
    ActivityInfo info = Activity.getExecutionContext().getInfo();
    System.out.println(String.format("%s  %-22s %s", info.getWorkflowId(), info.getActivityType(), text));
  }

  @Override
  public String sendInvoice(Invoice invoice) {
    Work.work(invoice.stepSeconds);
    say("sent, $" + Numbers.money(invoice.amount));
    return "sent";
  }

  @Override
  public String offerEarlyDiscount(Invoice invoice) {
    Work.work(invoice.stepSeconds);
    say("offered 2% for paying early");
    return "2% offered";
  }

  @Override
  public String collectPayment(Invoice invoice) {
    Work.work(invoice.stepSeconds);
    say("collected $" + Numbers.money(invoice.amount));
    return "paid";
  }
}
