/*
 * What the versions, the worker and the release steps share: `releases/shared.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package releases;

import blocks.Runner;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** The names an invoice's workers and its release steps agree on, and the workflow's input. */
public final class Shared {
  /** The task queue the Python workers poll. An invoice started there is carried out by Python. */
  public static final String PYTHON_TASK_QUEUE = "invoices";

  /** The task queue invoices run on in Java. Both versions' workers poll it. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /** The deployment whose versions the Python workers are. */
  public static final String PYTHON_DEPLOYMENT = "invoices";

  /**
   * The deployment whose versions the Java workers are. The service routes each invoice by deployment and build.
   *
   * <p>It is not Python's deployment: the two would be one set of versions on two task queues, and making a build
   * current would move the invoices of both languages. With a deployment each, a language's versions are released
   * on their own.
   */
  public static final String DEPLOYMENT = PYTHON_DEPLOYMENT + Runner.LANGUAGE;

  /** The versions, oldest first. In a pipeline the build id would be the image tag or commit. */
  public static final List<String> BUILDS = Collections.unmodifiableList(Arrays.asList("v1", "v2"));

  /**
   * A variable of the environment that makes a worker run the patched version 2 in place of its build's code.
   *
   * <p>No build has the patched code: it is what {@code Check} tries a running invoice against. A test sets this to any
   * value to run an invoice on it, where Python's tests hand a worker of their own the class.
   */
  public static final String PATCHED_VARIABLE = "RELEASES_PATCHED";

  private Shared() {}

  /**
   * Say whether a worker runs the patched version 2 in place of its build's code.
   *
   * @return True when {@code RELEASES_PATCHED} is set.
   */
  public static boolean patched() {
    String asked = System.getenv(PATCHED_VARIABLE);
    return asked != null && !asked.isEmpty();
  }

  /**
   * The workflow's input. It travels as JSON with the names the Python dataclass has: {@code invoice_id},
   * {@code terms_seconds},
   * {@code step_seconds}.
   */
  public static final class Invoice {
    /** The business key, also used as the workflow id. */
    public String invoiceId;

    /** The total in dollars. */
    public double amount;

    /** How long the customer has to pay. Thirty days in life, seconds here. */
    public double termsSeconds = 20.0;

    /** How long each pretend call takes. */
    public double stepSeconds = 1.0;

    /** Make an empty invoice, for the converter to fill. */
    public Invoice() {}

    /**
     * Make an invoice with the usual terms and waits.
     *
     * @param invoiceId The business key.
     * @param amount The total in dollars.
     */
    public Invoice(String invoiceId, double amount) {
      this.invoiceId = invoiceId;
      this.amount = amount;
    }
  }
}
