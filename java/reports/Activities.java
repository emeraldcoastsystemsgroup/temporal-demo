/*
 * The names of a report's steps: the activities of `reports/activities.py`, under the names Python gives them.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package reports;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import java.util.Map;
import reports.Shared.ReportRequest;

/** The steps of a report. */
@ActivityInterface
public interface Activities {
  /**
   * Add up what the pretend bank has charged and refunded so far.
   *
   * @param request The report to make.
   * @return The number of orders, and the sums charged and refunded, under {@code orders}, {@code charged} and
   * {@code refunded}.
   */
  @ActivityMethod(name = "total_orders")
  Map<String, Object> totalOrders(ReportRequest request);

  /**
   * Send the report.
   *
   * @param request The report to send.
   * @param totals The sums, from {@code totalOrders}.
   * @return The line that was sent.
   */
  @ActivityMethod(name = "send_report")
  String sendReport(ReportRequest request, Map<String, Object> totals);
}
