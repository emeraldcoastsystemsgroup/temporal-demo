/*
 * A question for a person, and the wait for their answer: the state of `blocks/human.py` in Java.
 *
 * `HumanTask` is the class a workflow extends to get it, with the query and the update a page uses.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.TimerOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** One open question at a time, and the choice a person made. */
public final class Human {
  /** The name of the failure a refused decision has. It is the name of the error Python raises for it. */
  public static final String REFUSED = "ValueError";

  private Map<String, Object> question;
  private List<String> options;
  private String choice;

  /** Make one for a run of a workflow, with no question open. */
  public Human() {}

  /**
   * Pause until a person picks one of the options, or the time passes; return the choice.
   *
   * <p>While it waits the workflow holds no worker and no memory: the timer lives in the Temporal Service, so the wait
   * may be minutes or months and survives any restart.
   *
   * @param question What the person has to decide.
   * @param options The choices they have.
   * @param timeout How long to wait for them.
   * @param onTimeout The choice to assume when nobody answered in time.
   * @return The choice that was made.
   */
  public String ask(String question, List<String> options, Duration timeout, String onTimeout) {
    Map<String, Object> asked = new LinkedHashMap<>();
    asked.put("question", question);
    asked.put("options", options);
    asked.put("timeout_seconds", timeout.toMillis() / 1000.0);
    this.question = asked;
    this.options = options;
    this.choice = null;
    try {
      TimerOptions deadline = TimerOptions.newBuilder().setSummary("deadline for: " + question).build();
      if (!Workflow.await(timeout, deadline, () -> choice != null)) {
        choice = onTimeout;
      }
    } finally {
      this.question = null;
    }
    return choice;
  }

  /**
   * Record a decision that arrived by any route: the update {@code decide}, or a workflow's own signals.
   *
   * @param choice What the person chose. One that is not offered now is ignored.
   */
  public void record(String choice) {
    if (question != null && options.contains(choice)) {
      this.choice = choice;
    }
  }

  /**
   * Say whether a question is open.
   *
   * @return True while the workflow waits for a person.
   */
  public boolean asking() {
    return question != null;
  }

  /**
   * Return the open question and its options, or null when nothing waits for a person.
   *
   * @return The question.
   */
  public Map<String, Object> awaiting() {
    return question;
  }

  /**
   * Refuse a decision when nothing is waiting or the choice is not offered. Nothing of it reaches the history.
   *
   * @param choice The choice to check.
   */
  public void check(String choice) {
    if (question == null) {
      throw ApplicationFailure.newFailure("nothing is waiting for a decision", REFUSED);
    }
    if (!options.contains(choice)) {
      String offered = "['" + String.join("', '", options) + "']";
      throw ApplicationFailure.newFailure("'" + choice + "' is not one of " + offered, REFUSED);
    }
  }
}
