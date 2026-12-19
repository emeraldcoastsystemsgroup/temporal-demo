/*
 * The workflow that finds open tickets nobody told Temporal about: `SweepWorkflow` of `tickets/workflow.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tickets;

import blocks.Policy;
import connect.Shared.Call;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** One look at the ticket system's open tickets. */
public final class SweepWorkflowImpl implements SweepWorkflow {
  /** How many tickets one look reads. */
  private static final int LIMIT = 50;

  /** Make the workflow. The worker makes one for each run it carries out. */
  public SweepWorkflowImpl() {}

  @Override
  @SuppressWarnings("unchecked")
  public List<Integer> run() {
    Map<String, Object> where = new LinkedHashMap<>();
    where.put("owner", Shared.OWNER);
    where.put("repo", Shared.PROJECT);
    where.put("state", "open");
    where.put("type", "issues");
    where.put("limit", LIMIT);
    Call open = new Call(where).keep("number", "title", "user", "html_url");
    // The answer is a list of tickets, each a map, because that is what the ticket system's JSON holds.
    List<Map<String, Object>> listed =
        (List<Map<String, Object>>) connect.Shared.use("gitea.issueListIssues", "List the open tickets", open);
    return Policy.steps(Sweep.class, 60, "Start what is missing").findUnknown(listed);
  }
}
