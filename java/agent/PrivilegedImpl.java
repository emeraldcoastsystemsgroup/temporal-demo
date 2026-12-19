/*
 * The two steps that change something in the order system: `shop_order` and `shop_decide` of `agent/activities.py`
 * in Java.
 *
 * Only the privileged worker (`./bin/java agent.Worker --privileged`) registers them, and it registers nothing else.
 * The workflow asks for them only after a person agreed.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.ToolCall;
import agent.Shared.ToolRequest;
import agent.Shared.ToolUse;
import io.temporal.failure.ApplicationFailure;
import java.util.ArrayList;
import java.util.List;

/** What a Java worker on the privileged task queue runs for its two steps. */
public final class PrivilegedImpl implements Privileged {
  /** Make the steps, for the privileged worker to register. */
  public PrivilegedImpl() {}

  @Override
  public ToolUse shopOrder(ToolRequest request) {
    return privileged(request, "order");
  }

  @Override
  public ToolUse shopDecide(ToolRequest request) {
    return privileged(request, "decide");
  }

  /**
   * Run one of the order system's commands that change something.
   *
   * @param request The conversation and the call.
   * @param command The command this activity is for.
   * @return What came back.
   * @throws ApplicationFailure The call is for another command than this activity's.
   */
  private static ToolUse privileged(ToolRequest request, String command) {
    try {
      ToolCall call = ActivitiesImpl.whole(request.call);
      List<String> words = call.name.equals(Toolbox.SHOP) ? Toolbox.shopWords(call) : new ArrayList<String>();
      if (words.isEmpty() || !words.get(0).equals(command)) {
        throw ApplicationFailure.newNonRetryableFailure(
            "shop_" + command + " runs only shop " + command, "WrongTool");
      }
      double began = ActivitiesImpl.now();
      ActivitiesImpl.say(request.chat + ": shop " + String.join(" ", words));
      boolean ok = true;
      String output;
      try {
        output = new Shop(ActivitiesImpl.client()).run(words, Toolbox.PRIVILEGED);
      } catch (Shop.ShopError error) {
        ok = false;
        output = error.getMessage();
      }
      return ActivitiesImpl.used(request, call, ok, output, began);
    } catch (RuntimeException error) {
      throw ActivitiesImpl.asPython(error);
    }
  }
}
