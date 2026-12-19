/*
 * The payroll workflow's name: that of `payroll/workflows.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package payroll;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.util.Map;
import payroll.Shared.PayRun;

/** Calculate one employee's pay and send it. */
@WorkflowInterface
public interface PayrollWorkflow {
  /**
   * Run the payment to the end; return what was paid.
   *
   * @param run The employee, the bank account and the gross pay.
   * @return What was paid, under {@code employee}, {@code net} and {@code payment}.
   */
  @WorkflowMethod(name = "PayrollWorkflow")
  Map<String, Object> run(PayRun run);
}
