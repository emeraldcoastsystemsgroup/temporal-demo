/*
 * What the purchase worker and its starter share: `purchase/shared.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package purchase;

import blocks.Runner;
import blocks.Settings;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** What the purchase request's workflow, its steps and its starter agree on. */
public final class Shared {
  /** The task queue the Python workers poll. A request started there is carried out by Python. */
  public static final String PYTHON_TASK_QUEUE = "purchases";

  /** The task queue purchase requests are started on for Java, and Java workers poll. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /** Requests that total less than this (in dollars) are approved without a person. */
  public static final double AUTO_APPROVE_LIMIT = 1000.0;

  /**
   * Local files that stand in for outside systems. Not part of any workflow's state. Python's workers use the same
   * folder; the variable {@code PURCHASE_STATE} names another one.
   */
  public static final Path STATE_DIR = Settings.state("purchase");

  /** How many times the pretend supplier has been asked about each purchase order. */
  public static final Path SUPPLIER = STATE_DIR.resolve("supplier.json");

  private Shared() {}

  /** One line of a request. It travels with the names the Python dataclass has: {@code unit_price}. */
  public static final class LineItem {
    /** What is asked for. */
    public String sku;

    /** How many of it. */
    public int quantity;

    /** What one of them costs, in dollars. */
    public double unitPrice;

    /** Make an empty line, for the converter to fill. */
    public LineItem() {}

    /**
     * Make a line.
     *
     * @param sku What is asked for.
     * @param quantity How many of it.
     * @param unitPrice What one of them costs, in dollars.
     */
    public LineItem(String sku, int quantity, double unitPrice) {
      this.sku = sku;
      this.quantity = quantity;
      this.unitPrice = unitPrice;
    }
  }

  /**
   * The workflow's input. It travels with the names the Python dataclass has: {@code request_id}, {@code step_seconds},
   * {@code approval_timeout_seconds}, {@code supplier_checks_needed}.
   */
  public static final class PurchaseRequest {
    /** The business key, also used as the workflow id. */
    public String requestId;

    /** Who asked. */
    public String requester;

    /** The lines; the workflow checks each one in a loop. */
    public List<LineItem> items = new ArrayList<>();

    /** How long each pretend call takes. */
    public double stepSeconds = 1.0;

    /** How long a manager has to decide before the request is rejected. */
    public int approvalTimeoutSeconds = 300;

    /** How many status checks before the pretend supplier confirms. */
    public int supplierChecksNeeded = 3;

    /** Make an empty request, for the converter to fill. */
    public PurchaseRequest() {}

    /**
     * Make a request with the usual waits.
     *
     * @param requestId The business key.
     * @param requester Who asked.
     * @param items The lines.
     */
    public PurchaseRequest(String requestId, String requester, List<LineItem> items) {
      this.requestId = requestId;
      this.requester = requester;
      this.items = items;
    }
  }

  /**
   * Round an amount to cents as Python's {@code round(amount, 2)} does, so a total is the same number in both
   * languages.
   *
   * <p>Python rounds the number's exact value, and takes the even cent when it lies exactly between two: 0.125 is
   * 0.12, and 2.675, which is a little less than it reads, is 2.67. {@code Math.round(amount * 100) / 100.0} gives
   * 0.13.
   *
   * @param amount The amount in dollars.
   * @return The amount with two digits after the point.
   */
  public static double cents(double amount) {
    if (Double.isNaN(amount) || Double.isInfinite(amount)) {
      return amount;
    }
    double rounded = new BigDecimal(amount).setScale(2, RoundingMode.HALF_EVEN).doubleValue();
    // Less than half a cent below nothing stays below nothing, as in Python: -0.0.
    return rounded == 0 ? Math.copySign(0.0, amount) : rounded;
  }
}
