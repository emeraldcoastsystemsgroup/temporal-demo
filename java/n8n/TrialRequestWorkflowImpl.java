/*
 * `TrialRequestWorkflow`: the process that n8n's webhook starts, as a Temporal workflow of its own. `n8n/workflow.py`
 * in Java.
 *
 * The steps are those of the n8n workflow it replaces, in the same order: open the customer record, reserve the device,
 * wait three seconds, tell the account manager when the device is worth more than $1,000, and tell the customer. A
 * worker that dies takes nothing with it: another one goes on at the step where it stopped.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import blocks.Policy;
import io.temporal.workflow.TimerOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import n8n.Shared.TrialRequest;

/** One trial request, from n8n's webhook to the customer's notice. */
public final class TrialRequestWorkflowImpl implements TrialRequestWorkflow {
  /** How long one call to a service is expected to take. */
  public static final int STEP_SECONDS = 10;

  /** The step the process is at: {@code starting} before the first one. */
  private String stage = "starting";

  /** Make the workflow. The worker makes one for each run it carries out. */
  public TrialRequestWorkflowImpl() {}

  @Override
  public String stage() {
    return stage;
  }

  @Override
  public Map<String, String> run(TrialRequest trial) {
    step("Open the customer record").openCustomerRecord(trial);
    step("Reserve the device").reserveDevice(trial);
    stage = "Wait " + Shared.WAIT_SECONDS + " seconds";
    TimerOptions waiting = TimerOptions.newBuilder().setSummary(stage).build();
    Workflow.newTimer(Duration.ofSeconds(Shared.WAIT_SECONDS), waiting).get();
    if (trial.value > Shared.MANAGER_ABOVE) {
      step("Tell the account manager").tellAccountManager(trial);
    }
    step("Tell the customer").tellTheCustomer(trial);
    stage = "completed";
    Map<String, String> ended = new LinkedHashMap<>();
    ended.put("state", "completed");
    ended.put("last", "Tell the customer");
    return ended;
  }

  /** Make the steps for one step of the process, under the label the n8n node had. */
  private Activities step(String label) {
    stage = label;
    return Policy.steps(Activities.class, STEP_SECONDS, label);
  }
}
