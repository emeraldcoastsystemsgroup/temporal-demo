/*
 * The name of the handles step: the activity of `handles/activities.py`, under the name Python gives it.
 *
 * The workflow calls the step through this interface; `ActivitiesImpl` is what a Java worker runs for it. Because the
 * name is Python's, a Python worker's step answers a Java workflow, and this one answers a Python workflow.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package handles;

import agent.Shared.BlobRef;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

/** The step of one agent's worker. */
@ActivityInterface
public interface Activities {
  /**
   * Open a handle, count the words of its text, and seal the report under the same agent.
   *
   * @param task The handle of the text.
   * @return The handle of the report, sealed with the agent's active key.
   */
  @ActivityMethod(name = "work")
  BlobRef work(BlobRef task);
}
