/*
 * The names of the agent's steps: the activities of `agent/activities.py`, under the names Python gives them.
 *
 * A workflow calls a step through this interface; `ActivitiesImpl` is what a Java worker runs for it. Because the
 * names are Python's, a Python worker's steps answer a Java workflow, and these answer a Python workflow.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.Outcome;
import agent.Shared.Post;
import agent.Shared.Step;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

/**
 * The two activities: one agentic turn (from inside), and one whole post (from outside). A third stops a post.
 *
 * <p>Both ask the harness for a piece of work, wait while it is done, and return what the model was sent and what it
 * wrote. The harness is a separate process, so a worker that dies here loses nothing: the next attempt asks for the
 * same piece of work by name, and joins it or gets its result.
 */
@ActivityInterface
public interface Activities {
  /**
   * Carry out one turn of the agent: one model call and the tools it asked for.
   *
   * @param step The post, the turn's number and a person's answers.
   * @return What the turn gave, and whether the agent wants another one.
   */
  @ActivityMethod(name = "agentic_turn")
  Outcome agenticTurn(Step step);

  /**
   * Let the agent answer a whole post, with as many turns as it needs.
   *
   * @param step The post, and a person's answers.
   * @return The agent's answer, or the question it has for a person.
   */
  @ActivityMethod(name = "answer_post")
  Outcome answerPost(Step step);

  /**
   * Tell the harness to leave a post alone: a person stopped it, perhaps while Temporal waited to try again.
   *
   * @param post The post that is not wanted any more.
   * @return Nothing. It is declared {@code Void} and not {@code void}, so that it records one empty value as Python
   * does.
   */
  @ActivityMethod(name = "stop_agent")
  Void stopAgent(Post post);
}
