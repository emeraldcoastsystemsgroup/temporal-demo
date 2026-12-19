/*
 * Names, settings and helpers shared by the order worker and the command-line starter: `tour/shared.py` in Java.
 *
 * Everything that both sides of a Temporal application must agree on lives here: the task queue name and the
 * workflow's input type. A worker and a client that disagree on the task queue name never meet: the client's work
 * waits in a queue no worker polls.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tour;

import blocks.Runner;
import blocks.Settings;
import blocks.Store;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/** What the order's workflow, its steps and its starter agree on. */
public final class Shared {
  /** The task queue the Python workers poll. A run started there is carried out by Python. */
  public static final String PYTHON_TASK_QUEUE = "orders";

  /** The task queue orders are started on for Java, and Java workers poll. Created by the service on first use. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /** Orders at or above this amount (in dollars) wait for a person to approve them. */
  public static final double APPROVAL_THRESHOLD = 1000.0;

  /** Local files that stand in for outside systems. Not part of any workflow's state. Python's workers use the same. */
  public static final Path STATE_DIR = Settings.state("tour");

  /** The pretend bank's record of charges and refunds, keyed by order id. */
  public static final Path LEDGER = STATE_DIR.resolve("ledger.json");

  /** While this file exists the pretend shipping carrier answers 503, so the shipping step fails and retries. */
  public static final Path CARRIER_DOWN = STATE_DIR.resolve("carrier-down");

  /** Holds the number of the next order id (order-1001, order-1002, ...). */
  public static final Path ORDER_COUNTER = STATE_DIR.resolve("next-order");

  private Shared() {}

  /**
   * The workflow's input. Temporal stores it as JSON in the first event of the workflow's history, with the names
   * the Python dataclass has: {@code order_id}, {@code step_seconds}, {@code approval_timeout_seconds}.
   */
  public static final class Order {
    /** The business key. Also used as the workflow id and as the bank's idempotency key. */
    public String orderId;

    /** Where the receipt goes. */
    public String customer;

    /** The order total in dollars. At or above APPROVAL_THRESHOLD the order waits for approval. */
    public double amount;

    /** How long each pretend API call takes. Below 1 second the steps stay quiet (load tests). */
    public double stepSeconds = 5.0;

    /** How long to wait for a decision before cancelling the order. */
    public int approvalTimeoutSeconds = 120;

    /** Make an empty order, for the converter to fill. */
    public Order() {}

    /**
     * Make an order with the usual waits.
     *
     * @param orderId The business key.
     * @param customer Where the receipt goes.
     * @param amount The order total in dollars.
     */
    public Order(String orderId, String customer, double amount) {
      this.orderId = orderId;
      this.customer = customer;
      this.amount = amount;
    }
  }

  /**
   * Take the next order id from the counter file, safely across processes and across languages.
   *
   * <p>The workflow id is the business key, so two starters must never hand out the same number.
   *
   * @return The id, for example {@code order-1001}.
   */
  public static String nextOrderId() {
    return Store.locked(
        ORDER_COUNTER,
        () -> {
          try {
            String text =
                Files.exists(ORDER_COUNTER)
                    ? new String(Files.readAllBytes(ORDER_COUNTER), StandardCharsets.UTF_8).trim()
                    : "";
            int number = text.isEmpty() ? 1001 : Integer.parseInt(text);
            Files.write(ORDER_COUNTER, String.valueOf(number + 1).getBytes(StandardCharsets.UTF_8));
            return "order-" + number;
          } catch (IOException failed) {
            throw new UncheckedIOException(failed);
          }
        });
  }
}
