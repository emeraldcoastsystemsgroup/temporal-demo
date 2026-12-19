/*
 * Your existing code: five of your hundred APIs. Nothing here knows about Temporal. `pipeline/processes.py` in Java.
 *
 * In real life each method calls a service (an HTTP API, a database, an ERP, a vendor). Here each one waits a second
 * and adds a field, so you can watch the record grow from step to step.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package pipeline;

import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/** The five calls. Each takes the contract's record so far and returns a new one with a field more. */
public final class Processes {
  /** How long each pretend call takes, in seconds. The variable {@code PIPELINE_CALL_SECONDS} sets another length. */
  public static final double CALL_SECONDS = callSeconds();

  private Processes() {}

  /**
   * Look up the customer.
   *
   * @param data The contract's record so far.
   * @return The record, with {@code customer_id} added.
   */
  public static Map<String, Object> step1(Map<String, Object> data) {
    call();
    return with(data, "customer_id", "C-" + ((String) field(data, "customer")).toUpperCase(Locale.ROOT));
  }

  /**
   * Run a credit check.
   *
   * @param data The contract's record so far.
   * @return The record, with {@code credit_score} added.
   */
  public static Map<String, Object> step2(Map<String, Object> data) {
    call();
    return with(data, "credit_score", 720);
  }

  /**
   * Price a quote from the credit score.
   *
   * @param data The contract's record so far.
   * @return The record, with {@code price} added.
   */
  public static Map<String, Object> step3(Map<String, Object> data) {
    call();
    return with(data, "price", ((Number) field(data, "credit_score")).doubleValue() >= 700 ? 1200.0 : 1500.0);
  }

  /**
   * Create the contract.
   *
   * @param data The contract's record so far.
   * @return The record, with {@code contract_id} added.
   */
  public static Map<String, Object> step4(Map<String, Object> data) {
    call();
    String customerId = (String) field(data, "customer_id");
    return with(data, "contract_id", "K-" + customerId.substring(Math.min(2, customerId.length())) + "-001");
  }

  /**
   * Send the contract to the customer.
   *
   * @param data The contract's record so far.
   * @return The record, with {@code sent} added.
   */
  public static Map<String, Object> step5(Map<String, Object> data) {
    call();
    return with(data, "sent", true);
  }

  /** Wait as long as a call takes. */
  private static void call() {
    try {
      Thread.sleep(Math.round(CALL_SECONDS * 1000));
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("the call was cut off", stopped);
    }
  }

  /** Copy the record and add a field. A record has its fields in the order of their names, wherever it is printed. */
  private static Map<String, Object> with(Map<String, Object> data, String name, Object value) {
    Map<String, Object> more = new TreeMap<>(data);
    more.put(name, value);
    return more;
  }

  /** Read a field the record must have. One that is missing fails the call and is named in the error. */
  private static Object field(Map<String, Object> data, String name) {
    return Objects.requireNonNull(data.get(name), "'" + name + "'");
  }

  private static double callSeconds() {
    String named = System.getenv("PIPELINE_CALL_SECONDS");
    return named == null || named.isEmpty() ? 1.0 : Double.parseDouble(named);
  }
}
