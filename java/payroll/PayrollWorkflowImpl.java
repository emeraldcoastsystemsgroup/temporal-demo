/*
 * The payroll workflow. Nothing in it mentions encryption. `payroll/workflows.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package payroll;

import blocks.Cancel;
import blocks.Policy;
import java.util.LinkedHashMap;
import java.util.Map;
import payroll.Shared.PayRun;

/** The payment's process: two steps, one after the other. */
public final class PayrollWorkflowImpl implements PayrollWorkflow {
  /** Make the workflow. The worker makes one for each run it carries out. */
  public PayrollWorkflowImpl() {}

  @Override
  public Map<String, Object> run(PayRun run) {
    try {
      Map<String, Double> pay = Policy.steps(Activities.class, run.stepSeconds, "Calculate pay").calculatePay(run);
      double net = pay.get("net");
      String payment = Policy.steps(Activities.class, run.stepSeconds, "Pay the employee").payEmployee(run, net);
      Map<String, Object> paid = new LinkedHashMap<>();
      paid.put("employee", run.employee);
      paid.put("net", net);
      paid.put("payment", payment);
      return paid;
    } catch (RuntimeException error) {
      // A cancel reaches the workflow as the failure of the step it waited for; it ends the run as cancelled.
      throw Cancel.isCancel(error) ? Cancel.cancelled(error) : error;
    }
  }
}
