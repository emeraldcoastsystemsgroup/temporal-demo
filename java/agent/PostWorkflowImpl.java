/*
 * The workflow that answers one post: the harness seen from inside. `PostWorkflow` of `agent/workflows.py` in Java.
 *
 * It is one post, and every agentic turn is an activity. Both this workflow and the conversation's store what the
 * model was sent and what it answered.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.Outcome;
import agent.Shared.Post;
import agent.Shared.Reply;
import agent.Shared.Step;
import blocks.Cancel;
import blocks.Policy;
import io.temporal.failure.ApplicationFailure;

/** One post. Temporal makes an object of this class for every post, and its fields are what the run holds. */
public final class PostWorkflowImpl extends AsksPeople implements PostWorkflow {
  /** The longest one turn may take, in seconds. */
  public static final int TURN_SECONDS = 600;

  private String stage = "starting";

  /** Make the workflow. The worker makes one for each run it carries out. */
  public PostWorkflowImpl() {}

  @Override
  public Reply run(Post post) {
    try {
      return untilAnswered(post);
    } catch (RuntimeException error) {
      if (!Cancel.isCancel(error)) {
        throw error;
      }
      // A cancelled workflow can ask for nothing more in Java, so the harness is told apart from the cancel.
      Cancel.afterwards(() -> letGo(post));
      throw Cancel.cancelled(error);
    }
  }

  /** Go round the loop with the harness until it has answered, or has gone round too often without an answer. */
  private Reply untilAnswered(Post post) {
    Reply reply = new Reply();
    for (int turn = 1; turn <= Shared.MAX_TURNS; turn++) {
      stage = "turn " + turn;
      Outcome outcome = untilDecided(new Step(post, turn), this::turn);
      reply.turns = turn;
      reply.text = outcome.response;
      reply.tokensIn += outcome.tokensIn;
      reply.tokensOut += outcome.tokensOut;
      if (outcome.status.equals("done")) {
        stage = "answered";
        return reply;
      }
    }
    throw ApplicationFailure.newFailure("stopped after " + Shared.MAX_TURNS + " turns without an answer",
        "TooManyTurns");
  }

  /** Run one agentic turn as an activity. */
  private Outcome turn(Step step) {
    String summary = "Agentic turn " + step.turn + (step.answers.isEmpty() ? "" : ", continued");
    return Policy.steps(Activities.class, TURN_SECONDS, summary).agenticTurn(step);
  }

  @Override
  public String stage() {
    return stage;
  }
}
