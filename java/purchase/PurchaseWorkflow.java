/*
 * The purchase workflow's name, and the names of what a client may send it and ask it: those of
 * `purchase/workflows.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package purchase;

import blocks.AsksAPerson;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.util.Map;
import purchase.Shared.PurchaseRequest;

/**
 * Check every line, approve by policy or by a manager, order, and wait for the supplier to confirm.
 *
 * <p>A manager decides through the shared {@code decide} update, and a page reads the open question with the query
 * {@code awaiting} (both from {@code AsksAPerson}). The query {@code stage} reads where the request is without
 * changing anything.
 */
@WorkflowInterface
public interface PurchaseWorkflow extends AsksAPerson {
  /**
   * Run the request to the end; return what happened.
   *
   * @param request The lines, the requester and the limits.
   * @return How the request ended: {@code request}, {@code total} and {@code decision}, and for an approved one
   * {@code po} and
   *     {@code supplier_checks}.
   */
  @WorkflowMethod(name = "PurchaseWorkflow")
  Map<String, Object> run(PurchaseRequest request);

  /**
   * Where the request is now, in words.
   *
   * @return The stage.
   */
  @QueryMethod(name = "stage")
  String stage();
}
