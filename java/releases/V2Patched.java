/*
 * Version 2 as a patch: one version of the code that is right for old and new invoices. `releases/v2_patched.py` in
 * Java.
 *
 * `Workflow.getVersion` answers with the default version while replaying an invoice that passed this point before
 * the change, so it keeps to the old path, and with 1 for every other one. Once no old invoice is left the question
 * can be deleted.
 *
 * It is Java's way to ask what Python asks with `workflow.patched`, and it notes the answer in the history in a
 * marker of its own kind. So an invoice that the patched code started in one language cannot be continued by the
 * patched code of the other: each language replays its own histories.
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

/** AUTO_UPGRADE: a running invoice moves to the newest version at its next step. */
public final class V2Patched implements InvoiceWorkflow {
  /** The name of the change, the same as in Python. */
  public static final String EARLY_DISCOUNT = "early-discount";

  /** Make the workflow. The worker makes one for each run it carries out. */
  public V2Patched() {}

  @Override
  @WorkflowVersioningBehavior(VersioningBehavior.AUTO_UPGRADE)
  public String run(Invoice invoice) {
    double seconds = invoice.stepSeconds;
    Policy.steps(Activities.class, seconds, "Send the invoice").sendInvoice(invoice);
    if (Workflow.getVersion(EARLY_DISCOUNT, Workflow.DEFAULT_VERSION, 1) != Workflow.DEFAULT_VERSION) {
      Policy.steps(Activities.class, seconds, "New: offer early discount").offerEarlyDiscount(invoice);
    }
    Workflow.sleep(Policy.seconds(invoice.termsSeconds), TimerOptions.newBuilder().setSummary("Payment terms").build());
    Policy.steps(Activities.class, seconds, "Collect payment").collectPayment(invoice);
    return "paid (patched)";
  }
}
