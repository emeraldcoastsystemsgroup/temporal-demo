/*
 * The name of the workflow that holds a whole conversation, and of what a client may send it and ask it:
 * `ConversationWorkflow` of `agent/workflows.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.Conversation;
import blocks.AsksAPerson;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.UpdateMethod;
import io.temporal.workflow.UpdateValidatorMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.util.Map;

/**
 * From outside: the whole conversation. Each post is an activity, from the question to the response.
 *
 * <p>What happens in between is the harness's own business. A person posts with the update {@code post}, stops an
 * answer with the update {@code stop}, and allows or declines what the agent asks for through the shared {@code decide}
 * update (from
 * {@code AsksAPerson}). An update is used and not a signal because the caller gets an answer back: the post's number,
 * or why it was refused.
 */
@WorkflowInterface
public interface ConversationWorkflow extends AsksAPerson {
  /**
   * Answer one post after another until nobody has written for a day.
   *
   * @param conversation The posts so far. Empty for a new conversation.
   * @return How many posts were answered, in words.
   */
  @WorkflowMethod(name = "ConversationWorkflow")
  String run(Conversation conversation);

  /**
   * Accept a person's post. The response follows in {@code state}.
   *
   * @param text What the person wrote.
   * @param model The model that should answer. Empty, or left out, for the harness's default.
   * @param harness The harness that should answer. Empty, or left out, for the one that comes with the project.
   * @return The post's number.
   */
  @UpdateMethod(name = "post")
  int post(String text, String model, String harness);

  /**
   * Refuse an empty post, or one that comes while another is being answered. Nothing of it reaches the history.
   *
   * @param text What the person wrote.
   * @param model The model that should answer.
   * @param harness The harness that should answer.
   */
  @UpdateValidatorMethod(updateName = "post")
  void mayPost(String text, String model, String harness);

  /**
   * Stop answering the newest post. The conversation goes on with the next one.
   *
   * @return The post's number.
   */
  @UpdateMethod(name = "stop")
  int stop();

  /** Refuse when nothing is being answered; then nothing reaches the history. */
  @UpdateValidatorMethod(updateName = "stop")
  void mayStop();

  /**
   * Where the conversation is now.
   *
   * @return {@code waiting for a post}, {@code answering post 2}, or {@code ended}.
   */
  @QueryMethod(name = "stage")
  String stage();

  /**
   * Return the conversation so far, and whether an answer is on its way.
   *
   * @return The number of {@code posts}, whether it is {@code busy}, and the {@code log} of what was said.
   */
  @QueryMethod(name = "state")
  Map<String, Object> state();
}
