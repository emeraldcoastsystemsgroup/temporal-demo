/*
 * The invoice workflow's name. In Python each version of its code is a module with a class of this name
 * (`releases/v1.py`, `v2.py`, `v2_patched.py`); in Java each is a class that carries out this one interface
 * (`V1`, `V2`, `V2Patched`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package releases;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import releases.Shared.Invoice;

/**
 * Send an invoice, wait for the payment terms, collect.
 *
 * <p>Every version of the code has this workflow type, so a caller does not change when the code does. Which
 * version carries an invoice out is the Temporal Service's decision, by the build of the worker it gives the work to.
 */
@WorkflowInterface
public interface InvoiceWorkflow {
  /**
   * Run the invoice to the end.
   *
   * @param invoice The invoice to send and collect.
   * @return How the invoice ended.
   */
  @WorkflowMethod(name = "InvoiceWorkflow")
  String run(Invoice invoice);
}
