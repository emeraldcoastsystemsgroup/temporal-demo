/*
 * The step that starts a workflow for every open ticket that has none: `tickets/sweep.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tickets;

import blocks.Inbox.Message;
import io.temporal.activity.Activity;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowNotFoundException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** What a worker runs for the sweep's step. */
public final class SweepImpl implements Sweep {
  /** Make the steps, for a worker to register. */
  public SweepImpl() {}

  @Override
  public List<Integer> findUnknown(List<Map<String, Object>> listed) {
    WorkflowClient client = Activity.getExecutionContext().getWorkflowClient();
    // A ticket's workflow starts where this step's own worker takes work: `tickets-java`, or the queue the worker
    // was started for. Python's step names its own language's queue in the same place (`door.QUEUE`).
    String queue = Activity.getExecutionContext().getInfo().getActivityTaskQueue();
    List<Integer> unknown = new ArrayList<>();
    for (Map<String, Object> issue : listed) {
      int number = ((Number) issue.get("number")).intValue();
      try {
        client.newUntypedWorkflowStub(Shared.workflowId(number)).describe();
      } catch (WorkflowNotFoundException nobodyToldTemporal) {
        Message opened = new Message("sweep-" + number, "opened", new LinkedHashMap<String, Object>());
        if (Door.deliver(client, issue, opened, queue)) {
          unknown.add(number);
        }
      }
    }
    return unknown;
  }
}
