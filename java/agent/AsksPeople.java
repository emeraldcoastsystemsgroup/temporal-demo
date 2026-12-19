/*
 * What both of the agent's workflows do when a person has a say: the agent needs an agreement, or is told to stop.
 * `AsksPeople` of `agent/workflows.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.Answer;
import agent.Shared.Ask;
import agent.Shared.Outcome;
import agent.Shared.Post;
import agent.Shared.Step;
import blocks.HumanTask;
import blocks.Policy;
import io.temporal.failure.ActivityFailure;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Function;

/** A workflow that asks a person whenever the agent must, and tells the harness to let go of a stopped post. */
public abstract class AsksPeople extends HumanTask {
  /** How long the harness gets to let go of a post that was stopped, in seconds. */
  public static final int STOP_SECONDS = 10;

  /** How often the harness is asked to let go. */
  public static final int STOP_TRIES = 3;

  /** Make the part that asks people, for the workflow that extends it. */
  protected AsksPeople() {}

  /**
   * Do the work, asking a person whenever the agent must. While it waits, no worker and no model is busy.
   *
   * @param step The step to carry out.
   * @param work Carries the step out, as an activity.
   * @return The outcome, once no question is open.
   */
  protected Outcome untilDecided(Step step, Function<Step, Outcome> work) {
    Outcome outcome = work.apply(step);
    while (outcome.status.equals("asks")) {
      List<Answer> answers = new ArrayList<>();
      for (Ask ask : outcome.asks) {
        answers.add(ask(ask));
      }
      step.answers = answers;
      outcome = work.apply(step);
    }
    return outcome;
  }

  /** Ask a person whether the agent may do something. Nobody answering is a no. */
  private Answer ask(Ask ask) {
    String choice =
        human.ask(
            "The agent wants to run: " + ask.what,
            Arrays.asList("approve", "decline"),
            Duration.ofSeconds(Shared.APPROVAL_SECONDS),
            "decline");
    return new Answer(ask.id, choice.equals("approve"));
  }

  /**
   * Clean up after a post that was stopped. The harness may be gone, and then there is nothing to stop.
   *
   * @param post The post that is not wanted any more.
   */
  protected void letGo(Post post) {
    try {
      Activities steps =
          Workflow.newActivityStub(
              Activities.class, Policy.limitedOptions(STOP_SECONDS, STOP_TRIES, "Stop the agent").build());
      steps.stopAgent(post);
    } catch (ActivityFailure gone) {
      // the harness did not answer three times: there is nothing left to stop
    }
  }
}
