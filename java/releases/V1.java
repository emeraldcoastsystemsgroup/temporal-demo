/*
 * Version 1 of the invoice process: send it, wait for the terms, collect. `releases/v1.py` in Java.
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

/** PINNED: an invoice that starts on this version finishes on this version. */
public final class V1 implements InvoiceWorkflow {
  /** Make the workflow. The worker makes one for each run it carries out. */
  public V1() {}

  @Override
  @WorkflowVersioningBehavior(VersioningBehavior.PINNED)
  public String run(Invoice invoice) {
    double seconds = invoice.stepSeconds;
    Policy.steps(Activities.class, seconds, "Send the invoice").sendInvoice(invoice);
    Workflow.sleep(Policy.seconds(invoice.termsSeconds), TimerOptions.newBuilder().setSummary("Payment terms").build());
    Policy.steps(Activities.class, seconds, "Collect payment").collectPayment(invoice);
    return "paid (version 1)";
  }
}
