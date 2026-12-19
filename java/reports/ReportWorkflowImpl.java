/*
 * The report workflow: two steps, started by the schedule. `reports/workflows.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package reports;

import blocks.Cancel;
import blocks.Policy;
import java.util.Map;
import reports.Shared.ReportRequest;

/** The report's process. */
public final class ReportWorkflowImpl implements ReportWorkflow {
  /** Make the workflow. The worker makes one for each run it carries out. */
  public ReportWorkflowImpl() {}

  @Override
  public String run(ReportRequest request) {
    try {
      Map<String, Object> totals =
          Policy.steps(Activities.class, request.stepSeconds, "Total the orders").totalOrders(request);
      return Policy.steps(Activities.class, 1, "Send the report").sendReport(request, totals);
    } catch (RuntimeException error) {
      // A cancel reaches the workflow as the failure of the step it waited for; it ends the run as cancelled.
      throw Cancel.isCancel(error) ? Cancel.cancelled(error) : error;
    }
  }
}
