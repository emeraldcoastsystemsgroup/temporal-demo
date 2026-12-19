/*
 * Names the report worker, the schedule and the dashboard share: `reports/shared.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package reports;

import blocks.Runner;

/** What the report workflow, its steps and its schedule agree on. */
public final class Shared {
  /** The task queue the Python workers poll. A report started there is made by Python. */
  public static final String PYTHON_TASK_QUEUE = "reports";

  /** The task queue reports run on for Java, and Java workers poll. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /**
   * The name of the schedule that starts reports on the Java queue. There is only one: {@code Schedule.create} replaces
   * it, so reports never run twice. It is Python's name with the language at its end, so the two can exist at once.
   */
  public static final String SCHEDULE_ID = "nightly-report" + Runner.LANGUAGE;

  /**
   * Each run's workflow id starts with this; the service adds the time the run was due. Python's schedule starts its
   * runs as {@code report-<time>}: with the language in the name, two schedules that are due at the same moment do not
   * ask
   * for the same workflow id.
   */
  public static final String WORKFLOW_ID = "report" + Runner.LANGUAGE;

  private Shared() {}

  /** The workflow's input. */
  public static final class ReportRequest {
    /** What the report is called in the line it sends. */
    public String title;

    /** How long the pretend call that totals the orders takes. */
    public double stepSeconds = 1.0;

    /** Make an empty request, for the converter to fill. */
    public ReportRequest() {}

    /**
     * Make a request with the usual wait.
     *
     * @param title What the report is called.
     */
    public ReportRequest(String title) {
      this.title = title;
    }
  }
}
