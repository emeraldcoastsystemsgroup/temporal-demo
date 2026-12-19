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
 * From inside: one post. Each agentic turn is an activity.
 *
 * <p>Temporal sees each trip round the harness's loop, so it can retry one, time one, count them, and wait between
 * two of them. A person allows or declines what the agent asks for through the shared {@code decide} update (from
 * {@code AsksAPerson}).
 */
@WorkflowInterface
public interface PostWorkflow extends AsksAPerson {
  /**
   * Answer the post. When the workflow is cancelled, the harness is told to let go of it first.
   *
   * @param post The post being answered.
   * @return The response, the number of turns and the tokens used.
   */
  @WorkflowMethod(name = "PostWorkflow")
  Reply run(Post post);

  /**
   * Where the post is now.
   *
   * @return {@code starting}, {@code turn 2}, or {@code answered}.
   */
  @QueryMethod(name = "stage")
  String stage();
}
