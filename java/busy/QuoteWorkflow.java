/*
 * The price workflow's name: that of `QuoteWorkflow` in `busy/workflow.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package busy;

import busy.Shared.Quote;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/** One price from the partner. */
@WorkflowInterface
public interface QuoteWorkflow {
  /**
   * Ask until there is an answer.
   *
   * @param quote What to ask for.
   * @return The price.
   */
  @WorkflowMethod(name = "QuoteWorkflow")
  double run(Quote quote);
}
