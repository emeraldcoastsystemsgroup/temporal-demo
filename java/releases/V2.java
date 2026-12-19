/*
 * Version 2 of the invoice process: the same, with a new step before the wait. `releases/v2.py` in Java.
 *
 * Released as its own pinned version this is safe. Put on a worker in place of version 1 it would not be: an invoice
 * already waiting would replay its history against code that now does something else first. `Check` shows that.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package releases;

import blocks.Policy;
import io.temporal.common.VersioningBehavior;
import io.temporal.workflow.TimerOptions;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowVersioningBehavior;
import releases.Shared.Invoice;

/** The same workflow type as version 1: callers do not change. */
public final class V2 implements InvoiceWorkflow {
  /** Make the workflow. The worker makes one for each run it carries out. */
  public V2() {}

  @Override
  @WorkflowVersioningBehavior(VersioningBehavior.PINNED)
  public String run(Invoice invoice) {
    double seconds = invoice.stepSeconds;
    Policy.steps(Activities.class, seconds, "Send the invoice").sendInvoice(invoice);
    Policy.steps(Activities.class, seconds, "New in version 2: offer early discount").offerEarlyDiscount(invoice);
    Workflow.sleep(Policy.seconds(invoice.termsSeconds), TimerOptions.newBuilder().setSummary("Payment terms").build());
    Policy.steps(Activities.class, seconds, "Collect payment").collectPayment(invoice);
    return "paid (version 2)";
  }
}
