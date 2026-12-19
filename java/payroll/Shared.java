/*
 * What the payroll worker, its starter and the dashboard share, including the key: `payroll/shared.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package payroll;

import blocks.Codec;
import blocks.Connect;
import blocks.Runner;
import blocks.Settings;
import io.temporal.client.WorkflowClient;
import java.nio.file.Path;

/** What the payroll workflow, its steps and whoever starts it agree on. */
public final class Shared {
  /** The task queue the Python workers poll. A run started there is carried out by Python. */
  public static final String PYTHON_TASK_QUEUE = "payroll";

  /** The task queue payroll runs on for Java, and Java workers poll. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /** The environment variable that overrides the key's file with a key in base64. */
  public static final String KEY_VARIABLE = "PAYROLL_KEY";

  /**
   * The demo's key, made on first use and kept out of the repository. Python's workers and the pages' codec server
   * use the same file, so each reads what the other wrote. The variable {@code PAYROLL_STATE} names another folder for
   * it.
   */
  public static final Path KEY_FILE = Settings.state("payroll").resolve("payload.key");

  private Shared() {}

  /**
   * The workflow's input: the kind of data nobody wants on someone else's server.
   *
   * <p>{@code employeeNumber} and the rest are invented.
   */
  public static final class PayRun {
    /** The business key, also used as the workflow id. */
    public String runId;

    /** The employee's name. */
    public String employee;

    /** The employee's number in the pretend payroll system. */
    public String employeeNumber;

    /** The bank account the pay goes to. */
    public String bankAccount;

    /** The pay before tax, in dollars. */
    public double gross;

    /** How long each pretend call takes. */
    public double stepSeconds = 1.0;

    /** Make an empty run, for the converter to fill. */
    public PayRun() {}

    /**
     * Make a run with the usual waits.
     *
     * @param runId The business key.
     * @param employee The employee's name.
     * @param employeeNumber The employee's number.
     * @param bankAccount The bank account the pay goes to.
     * @param gross The pay before tax, in dollars.
     */
    public PayRun(String runId, String employee, String employeeNumber, String bankAccount, double gross) {
      this.runId = runId;
      this.employee = employee;
      this.employeeNumber = employeeNumber;
      this.bankAccount = bankAccount;
      this.gross = gross;
    }
  }

  /**
   * Make the codec with this application's keyring: {@code PAYROLL_KEY}, {@code PAYROLL_KEY_ID}, {@code
   * PAYROLL_KEY_RETIRED}.
   *
   * @return The codec.
   */
  public static Codec codec() {
    return Codec.load(KEY_VARIABLE, KEY_FILE);
  }

  /**
   * Connect a client that encrypts everything it sends and decrypts everything it receives.
   *
   * @return The connection.
   */
  public static WorkflowClient connectEncrypted() {
    return Connect.connect(Codec.encryptedConverter(codec()), null);
  }
}
