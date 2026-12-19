/*
 * The name of the workflow that answers one post, and of what a client may ask it: `PostWorkflow` of
 * `agent/workflows.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.Post;
import agent.Shared.Reply;
import blocks.AsksAPerson;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * One post: the agentic loop, from the person's words to the model's answer.
 *
 * <p>Each model call is an activity and each tool is one. A person allows or declines a tool that changes something
 * through the shared {@code decide} update (from {@code AsksAPerson}).
 */
@WorkflowInterface
public interface PostWorkflow extends AsksAPerson {
  /**
   * Go round the loop until the model answers without asking for a tool.
   *
   * @param post The post, and the conversation so far.
   * @return The answer, the number of model calls, the tokens, and the conversation with this post in it.
   */
  @WorkflowMethod(name = "PostWorkflow")
  Reply run(Post post);

  /**
   * Where the post is now.
   *
   * @return {@code starting}, {@code turn 2: the model}, {@code turn 2: shell: ls}, or {@code answered}.
   */
  @QueryMethod(name = "stage")
  String stage();
}
