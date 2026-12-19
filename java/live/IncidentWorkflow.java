/*
 * The incident's name in Temporal, and what a client may ask it and send it: those of `live/incident.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import blocks.AsksAPerson;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/** An incident: evidence, a model's advice, a person's yes, the fix, and the proof. */
@WorkflowInterface
public interface IncidentWorkflow extends AsksAPerson {
  /**
   * Work on one incident until it is fixed or a person takes over.
   *
   * @return How it ended, in one line.
   */
  @WorkflowMethod(name = "IncidentWorkflow")
  String run();
}
