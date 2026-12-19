/*
 * The steps of a report: `reports/activities.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package reports;

import blocks.Numbers;
import blocks.Store;
import blocks.Work;
import io.temporal.activity.Activity;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import reports.Shared.ReportRequest;

/** What a Java worker on the reports task queue runs for each step. */
public final class ActivitiesImpl implements Activities {
  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  /**
   * {@inheritDoc}
   *
   * <p>The ledger is the order workers' file, the same one whichever language charged the cards.
   */
  @Override
  public Map<String, Object> totalOrders(ReportRequest request) {
    Work.work(request.stepSeconds);
    List<Map<?, ?>> entries = new ArrayList<>();
    for (Object entry : Store.read(tour.Shared.LEDGER).values()) {
      if (entry instanceof Map) {
        entries.add((Map<?, ?>) entry);
      }
    }
    Map<String, Object> totals = new LinkedHashMap<>();
    totals.put("orders", entries.size());
    totals.put("charged", sum(entries, "charged"));
    totals.put("refunded", sum(entries, "refunded"));
    return totals;
  }

  @Override
  public String sendReport(ReportRequest request, Map<String, Object> totals) {
    double net = number(totals.get("charged")) - number(totals.get("refunded"));
    String line = request.title + ": " + count(totals.get("orders")) + " orders, $" + Numbers.money(net) + " net";
    System.out.println(Activity.getExecutionContext().getInfo().getWorkflowId() + "  " + line);
    return line;
  }

  /**
   * Add up one amount of every entry, to whole cents, as Python's {@code round(sum(...), 2)} does.
   *
   * @param entries The bank's entries, one for each order.
   * @param name The amount to add up: {@code charged} or {@code refunded}. An entry without it counts as nothing.
   * @return The sum. Of no entries it is the whole number 0, as in Python, and so travels as {@code 0}, not
   * {@code 0.0}.
   */
  private static Object sum(List<Map<?, ?>> entries, String name) {
    if (entries.isEmpty()) {
      return 0;
    }
    double[] amounts = new double[entries.size()];
    for (int at = 0; at < amounts.length; at++) {
      Object amount = entries.get(at).get(name);
      amounts[at] = amount == null ? 0.0 : number(amount);
    }
    return Double.parseDouble(Numbers.fixed(Numbers.total(amounts), 2, false));
  }

  /** Read a number that came as JSON: as a number, or as the text of one. */
  private static double number(Object value) {
    return value instanceof Number ? ((Number) value).doubleValue() : Double.parseDouble(String.valueOf(value));
  }

  /**
   * Write a count the way Python writes the value it was sent: {@code 2} for a whole number, {@code 2.0} for any other.
   */
  private static String count(Object value) {
    boolean fraction = value instanceof Double || value instanceof Float;
    return fraction ? Numbers.repr(((Number) value).doubleValue()) : String.valueOf(value);
  }
}
