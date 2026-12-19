/*
 * The report workflow's name: that of `reports/workflows.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package reports;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import reports.Shared.ReportRequest;

/** Total the orders and send the result. */
@WorkflowInterface
public interface ReportWorkflow {
  /**
   * Run the report; return the line it sent.
   *
   * @param request The report to make.
   * @return The line that was sent.
   */
  @WorkflowMethod(name = "ReportWorkflow")
  String run(ReportRequest request);
}
