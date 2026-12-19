/*
 * The step that starts a workflow for every open ticket that has none: the interface of `tickets/sweep.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tickets;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import java.util.List;
import java.util.Map;

/** The step of the sweep, under the name the Python worker has for it. */
@ActivityInterface
public interface Sweep {
  /**
   * Start a workflow for every ticket that has none, running or ended.
   *
   * @param listed The open tickets, as the ticket system describes them.
   * @return The numbers of the tickets that were unknown.
   */
  @ActivityMethod(name = "find_unknown")
  List<Integer> findUnknown(List<Map<String, Object>> listed);
}
