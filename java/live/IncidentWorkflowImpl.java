/*
 * An incident, as code: collect the evidence, get advice, ask a person, fix it, and check that it worked.
 * `live/incident.py` in Java. `Where.CodeLine` says which line of this file an incident stands on.
 *
 * Change it, build it, and start a worker with the new code while an incident is open: the incident carries on.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import blocks.HumanTask;
import blocks.Policy;
import io.temporal.failure.ActivityFailure;
import io.temporal.workflow.Async;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import live.Shared.Evidence;
import live.Shared.Release;

/** An incident: evidence, a model's advice, a person's yes, the fix, and the proof. */
public final class IncidentWorkflowImpl extends HumanTask implements IncidentWorkflow {
  /** How long a person has to answer. */
  private static final Duration LIMIT = Duration.ofMinutes(10);

  /** Make the workflow. The worker makes one for each run it carries out. */
  public IncidentWorkflowImpl() {}

  @Override
  public String run() {
    List<String> tried = new ArrayList<>();
    while (tried.size() < 3) {
      Promise<List<String>> log = Async.function(step("Read the log")::readLog);
      Promise<List<Release>> releases = Async.function(step("List the releases")::listReleases);
      String running = releases.get().get(0).version;
      Evidence evidence = new Evidence(log.get(), releases.get(), new ArrayList<>(tried));
      Shared.Advice said;
      try {
        said = ask("Ask the model").askModel(evidence);
      } catch (ActivityFailure noAdvice) {
        said = null;
      }

      Advice.Weighed asked = Advice.weigh(said, evidence, Workflow.currentTimeMillis() / 1000.0);
      String fix = human.ask(asked.question, asked.choices, LIMIT, Advice.HAND_OVER);
      if (fix.equals(Advice.HAND_OVER)) {
        break;
      }

      step("Apply the fix").applyFix(fix, running);
      if (Boolean.TRUE.equals(step("Check production").checkoutWorks())) {
        return "fixed: " + fix;
      }
      tried.add(fix);
    }
    return "handed over to a person";
  }

  /** Every step's timeouts and retries, and its label: tried again until it works. */
  private static Steps step(String summary) {
    return Policy.steps(Steps.class, 60, summary);
  }

  /** The same for the model, but it gets three tries. The incident does not depend on it. */
  private static Steps ask(String summary) {
    return Workflow.newActivityStub(Steps.class, Policy.limitedOptions(30, 3, summary).build());
  }
}
