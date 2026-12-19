/*
 * Activities: the steps of an order that touch the outside world. `tour/activities.py` in Java.
 *
 * An activity is an ordinary method. It may call an API, write a file, take minutes, or fail. Temporal runs it at
 * least once: when the worker dies in the middle, or the call throws, Temporal runs it again, possibly on another
 * worker. So every activity here is safe to repeat (idempotent).
 *
 * Nothing here calls a real bank or carrier. Each step waits about `stepSeconds` (the receipt at most 1 s, an undo at
 * most 2 s) and prints one line in the worker's terminal, so you can watch it happen; below one second it prints
 * nothing and the bank keeps no record (a load test). While it waits it sends heartbeats: a heartbeat tells the
 * service "this worker is alive and still on it", so a crashed worker is noticed within the heartbeat timeout
 * (seconds) instead of the step's full timeout.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tour;

import blocks.Numbers;
import blocks.Store;
import blocks.Work;
import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInfo;
import io.temporal.failure.ApplicationFailure;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.zip.CRC32;
import tour.Shared.Order;

/** What a Java worker on the orders task queue runs for each step. */
public final class ActivitiesImpl implements Activities {
  /** Steps shorter than this print nothing and skip the ledger: the load test would print thousands of lines. */
  public static final double QUIET_BELOW_SECONDS = 1.0;

  /** The name of the failure when the shipping carrier's API is down. It is the name of Python's exception. */
  public static final String CARRIER_UNAVAILABLE = "CarrierUnavailableError";

  private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss");
  private static final DateTimeFormatter TO_THE_SECOND = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");

  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  /** Print one line in the worker's terminal: time, order, step, what happened, and the attempt number. */
  private static void say(Order order, String text) {
    if (order.stepSeconds < QUIET_BELOW_SECONDS) {
      return;
    }
    ActivityInfo info = Activity.getExecutionContext().getInfo();
    String again = info.getAttempt() > 1 ? "  (attempt " + info.getAttempt() + ")" : "";
    String now = LocalDateTime.now().format(CLOCK);
    System.out.println(String.format("%s  %s  %-13s %s%s", now, order.orderId, info.getActivityType(), text, again));
  }

  /**
   * {@inheritDoc}
   *
   * <p>The order id is the idempotency key: the bank records the charge under it first. If the worker crashes before
   * the step finishes and Temporal runs it again, the bank sees the same key and does not charge twice. Real payment
   * APIs take an idempotency key for exactly this reason.
   */
  @Override
  public String chargeCard(Order order) {
    if (order.stepSeconds >= QUIET_BELOW_SECONDS) {
      boolean charged =
          Store.update(
              Shared.LEDGER,
              data -> {
                // Record the request, and charge the card if this order was not charged before.
                Map<String, Object> entry = entry(data, order.orderId);
                if (entry != null) {
                  Object requests = entry.get("requests");
                  entry.put("requests", (requests instanceof Number ? ((Number) requests).intValue() : 1) + 1);
                  return false;
                }
                Map<String, Object> charge = new LinkedHashMap<>();
                charge.put("charged", order.amount);
                charge.put("at", LocalDateTime.now().format(TO_THE_SECOND));
                charge.put("requests", 1);
                data.put(order.orderId, charge);
                return true;
              });
      if (charged) {
        say(order, "bank charged $" + Numbers.money(order.amount));
      } else {
        say(order, "bank already has this charge, no second charge");
      }
    }
    Work.work(order.stepSeconds);
    return "ch_" + order.orderId;
  }

  @Override
  public String reserveStock(Order order) {
    say(order, "warehouse reserving the item");
    Work.work(order.stepSeconds);
    return "res_" + order.orderId;
  }

  /**
   * {@inheritDoc}
   *
   * <p>The carrier is down while the CARRIER_DOWN file exists. The workflow's retry policy turns the failure into
   * retries with backoff; there is no retry loop here.
   */
  @Override
  public String shipOrder(Order order) {
    if (Files.exists(Shared.CARRIER_DOWN)) {
      say(order, "carrier API is down: 503");
      throw ApplicationFailure.newFailure("carrier API returned 503 Service Unavailable", CARRIER_UNAVAILABLE);
    }
    say(order, "carrier booked a pickup");
    Work.work(order.stepSeconds);
    CRC32 sum = new CRC32();
    sum.update(order.orderId.getBytes(StandardCharsets.UTF_8));
    return String.format("TRK-%06d", sum.getValue() % 1_000_000);
  }

  @Override
  public Void sendReceipt(Order order, String tracking) {
    say(order, "emailed receipt to " + order.customer + ", tracking " + tracking);
    Work.work(Math.min(order.stepSeconds, 1));
    return null;
  }

  @Override
  public Void releaseStock(Order order) {
    say(order, "warehouse released the item");
    Work.work(Math.min(order.stepSeconds, 2));
    return null;
  }

  /**
   * {@inheritDoc}
   *
   * <p>A cancel can cut the charge off before the bank saw it; then there is nothing to give back.
   */
  @Override
  public Void refundCard(Order order) {
    String done = "refunded";
    if (order.stepSeconds >= QUIET_BELOW_SECONDS) {
      done =
          Store.update(
              Shared.LEDGER,
              data -> {
                // Record the refund if there is a charge that was not refunded before.
                Map<String, Object> entry = entry(data, order.orderId);
                if (entry == null || !entry.containsKey("charged")) {
                  return "nothing";
                }
                if (entry.containsKey("refunded")) {
                  return "again";
                }
                entry.put("refunded", order.amount);
                return "refunded";
              });
    }
    if (done.equals("refunded")) {
      say(order, "bank refunded $" + Numbers.money(order.amount));
    } else if (done.equals("again")) {
      say(order, "bank already refunded this, no second refund");
    } else {
      say(order, "bank has no charge for this order, nothing to refund");
    }
    Work.work(Math.min(order.stepSeconds, 2));
    return null;
  }

  /**
   * Look up what the pretend bank recorded for one order.
   *
   * @param orderId The order's id.
   * @return The entry, or null when there is none.
   */
  public static Map<String, Object> ledgerEntry(String orderId) {
    return entry(Store.read(Shared.LEDGER), orderId);
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> entry(Map<String, Object> data, String orderId) {
    Object entry = data.get(orderId);
    return entry instanceof Map && !((Map<String, Object>) entry).isEmpty() ? (Map<String, Object>) entry : null;
  }
}
