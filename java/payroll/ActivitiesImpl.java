/*
 * The steps of a payroll payment. They see plain values: decryption happened before they were called.
 * `payroll/activities.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package payroll;

import blocks.Numbers;
import blocks.Work;
import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInfo;
import java.util.LinkedHashMap;
import java.util.Map;
import payroll.Shared.PayRun;

/** What a Java worker on the payroll task queue runs for each step. */
public final class ActivitiesImpl implements Activities {
  /** The pretend tax rate. */
  public static final double WITHHOLDING = 0.22;

  /** How many characters of the bank account a payment names. */
  private static final int ACCOUNT_SHOWN = 4;

  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  /** Print one line on the worker's console, with the step it belongs to. */
  private static void say(String text) {
    ActivityInfo info = Activity.getExecutionContext().getInfo();
    System.out.println(String.format("%s  %-16s %s", info.getWorkflowId(), info.getActivityType(), text));
  }

  /** Round an amount to whole cents as Python's {@code round(amount, 2)} does: a tie goes to the even cent. */
  private static double cents(double amount) {
    return Double.parseDouble(Numbers.fixed(amount, 2, false));
  }

  @Override
  public Map<String, Double> calculatePay(PayRun run) {
    Work.work(run.stepSeconds);
    double tax = cents(run.gross * WITHHOLDING);
    say("calculated");
    Map<String, Double> pay = new LinkedHashMap<>();
    pay.put("gross", run.gross);
    pay.put("tax", tax);
    pay.put("net", cents(run.gross - tax));
    return pay;
  }

  @Override
  public String payEmployee(PayRun run, double net) {
    Work.work(run.stepSeconds);
    say("paid");
    String account = run.bankAccount;
    int shown = Math.min(ACCOUNT_SHOWN, account.codePointCount(0, account.length()));
    String ending = account.substring(account.offsetByCodePoints(account.length(), -shown));
    return "$" + Numbers.money(net) + " to account ending " + ending;
  }
}
