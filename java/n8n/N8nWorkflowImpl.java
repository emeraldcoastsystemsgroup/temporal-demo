/*
 * The workflow that goes with one run in n8n: one activity for each node, in the order n8n comes to them.
 * `n8n/workflow.py` in Java.
 *
 * It does not know the n8n workflow. Each step says which node follows, so a branch or a loop in n8n is simply the
 * order of the steps here.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import blocks.Cancel;
import blocks.Policy;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import n8n.Shared.Again;
import n8n.Shared.Finished;
import n8n.Shared.Start;

/** One run in n8n, kept by Temporal. */
public final class N8nWorkflowImpl implements N8nWorkflow {
  /** How long one node may take. After that the next attempt joins it, so a longer one is not started twice. */
  public static final int NODE_SECONDS = 60;

  /** The node n8n is at: {@code starting} before the first node. */
  private String stage = "starting";

  /** Make the workflow. The worker makes one for each run it carries out. */
  public N8nWorkflowImpl() {}

  @Override
  public String stage() {
    return stage;
  }

  @Override
  public Map<String, String> run(Start start) {
    try {
      return follow(start);
    } catch (RuntimeException error) {
      if (Cancel.isCancel(error)) {
        // The cancel came through the step the run was waiting for. Thrown as it is, the run would end as failed.
        throw Cancel.cancelled(error);
      }
      throw error;
    }
  }

  /** Run node after node until n8n names no next one, and say how the run ended. */
  private Map<String, String> follow(Start start) {
    List<Finished> finished = new ArrayList<>();
    String node = start.node;
    while (node != null && !node.isEmpty()) {
      stage = node;
      Finished done = step(start, node, finished);
      finished.add(done);
      node = done.next;
    }
    Finished last = finished.get(finished.size() - 1);
    if (last.error != null && !last.error.isEmpty()) {
      throw ApplicationFailure.newNonRetryableFailure(last.node + ": " + last.error.get("message"), "NodeRefused");
    }
    stage = "completed";
    Map<String, String> ended = new LinkedHashMap<>();
    ended.put("state", "completed");
    ended.put("last", last.node);
    return ended;
  }

  /** Run one node. If n8n has lost the run, send it there again first. */
  private static Finished step(Start start, String node, List<Finished> finished) {
    while (true) {
      try {
        return Policy.steps(Activities.class, NODE_SECONDS, node).runNode(finished.size());
      } catch (ActivityFailure failure) {
        Throwable cause = failure.getCause();
        if (!(cause instanceof ApplicationFailure) || !lost((ApplicationFailure) cause)) {
          throw failure;
        }
      }
      String summary = "n8n was gone: send the run again, with " + finished.size() + " recorded steps";
      Policy.steps(Activities.class, NODE_SECONDS, summary).runAgain(new Again(start.request, finished));
    }
  }

  /** Say whether a step failed because n8n was restarted and does not know the run any more. */
  private static boolean lost(ApplicationFailure failure) {
    return ActivitiesImpl.UNKNOWN.equals(failure.getType());
  }
}
