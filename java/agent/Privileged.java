/*
 * The names of the two steps that change something in the order system: `shop_order` and `shop_decide` of
 * `agent/activities.py`, under the names Python gives them.
 *
 * They run only on the privileged task queue, `agent-privileged-java` (`agent-privileged` in Python), whose worker
 * (`./bin/java agent.Worker --privileged`) registers them and nothing else. The agent's own worker does not have
 * them, and its `run_tool` refuses them.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.ToolRequest;
import agent.Shared.ToolUse;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

/** The order system's commands that change something, each after a person agreed. */
@ActivityInterface
public interface Privileged {
  /**
   * Place an order: {@code shop order <item> <total>}.
   *
   * @param request The conversation and the call, which a person allowed.
   * @return The order, or why it was not placed.
   */
  @ActivityMethod(name = "shop_order")
  ToolUse shopOrder(ToolRequest request);

  /**
   * Answer another process's open decision: {@code shop decide <id> approve|reject}.
   *
   * @param request The conversation and the call, which a person allowed.
   * @return The process's confirmation, or why it refused.
   */
  @ActivityMethod(name = "shop_decide")
  ToolUse shopDecide(ToolRequest request);
}
