/*
 * The names of the agent's ordinary steps: `call_model` and `run_tool` of `agent/activities.py`, under the names
 * Python gives them.
 *
 * A workflow calls a step through this interface; `ActivitiesImpl` is what a Java worker runs for it. Because the
 * names are Python's, a Python worker's steps answer a Java workflow, and these answer a Python workflow. The two
 * steps that change something in the order system are in `Privileged`, which the agent's own worker does not have.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.ModelReply;
import agent.Shared.ModelRequest;
import agent.Shared.ToolRequest;
import agent.Shared.ToolUse;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

/**
 * One call of the model, and one ordinary tool.
 *
 * <p>Both are stateless. What they need comes in their input or from {@code Blobs}, and what they did goes back in
 * their result, so a worker that dies in the middle loses nothing: the next attempt, on any worker, does the same
 * again.
 */
@ActivityInterface
public interface Activities {
  /**
   * Send the conversation to the model once, with the tools it may ask for, and read its answer.
   *
   * @param request Where the conversation is, and what is new since the model's last answer.
   * @return What the model answered, the tools it asks for, and how long it took.
   */
  @ActivityMethod(name = "call_model")
  ModelReply callModel(ModelRequest request);

  /**
   * Run one ordinary tool: a shell command, a file of the workspace, or a look into the order system.
   *
   * @param request The conversation and the call.
   * @return What came back. A tool that failed is a result too: the model reads why.
   */
  @ActivityMethod(name = "run_tool")
  ToolUse runTool(ToolRequest request);
}
