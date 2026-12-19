/*
 * The names of a payroll payment's steps: the activities of `payroll/activities.py`, under the names Python gives
 * them.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package payroll;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import java.util.Map;
import payroll.Shared.PayRun;

/** The steps of a payroll payment. They see plain values: decryption happened before they were called. */
@ActivityInterface
public interface Activities {
  /**
   * Work out tax and net pay.
   *
   * @param run The employee and the gross pay.
   * @return The gross pay, the tax and the net pay, under {@code gross}, {@code tax} and {@code net}.
   */
  @ActivityMethod(name = "calculate_pay")
  Map<String, Double> calculatePay(PayRun run);

  /**
   * Send the money.
   *
   * @param run The employee and the bank account.
   * @param net The amount to send.
   * @return The amount and the account, in words.
   */
  @ActivityMethod(name = "pay_employee")
  String payEmployee(PayRun run, double net);
}
