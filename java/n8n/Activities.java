/*
 * The names of the two steps of a run in n8n: the activities of `n8n/activities.py`, under the names Python gives
 * them.
 *
 * The workflow calls a step through this interface; `ActivitiesImpl` is what a Java worker runs for it. Because the
 * names are Python's, a Python worker's steps answer a Java workflow, and these answer a Python workflow.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import n8n.Shared.Again;
import n8n.Shared.Finished;

/** Run one step of an n8n run, and send a run to n8n again after n8n was gone. */
@ActivityInterface
public interface Activities {
  /**
   * Let n8n run one step, and wait for what it gives.
   *
   * @param number The step's number in the run, from 0.
   * @return The node that ran, what it returned, and the node that follows.
   */
  @ActivityMethod(name = "run_node")
  Finished runNode(int number);

  /**
   * Send the run's request to n8n again, with the outputs that are recorded.
   *
   * @param again The request that started the run, and the outputs that are recorded.
   * @return Nothing. It is {@code Void}, not {@code void}, so that one empty value is recorded, as Python records one.
   */
  @ActivityMethod(name = "run_again")
  Void runAgain(Again again);
}
