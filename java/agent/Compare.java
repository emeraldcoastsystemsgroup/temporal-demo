/*
 * What a comparison of two models is asked, and what it reports. The values of `agent/compare.py` in Java;
 * `CompareWorkflow` is the workflow.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Analysis.Summary;
import agent.Analysis.Try;
import agent.Rerun.TurnFacts;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.TemporalFailure;
import java.util.ArrayList;
import java.util.List;

/** The values of a comparison. */
public final class Compare {
  /** How often an activity is tried before its failure is the result. */
  public static final int TRIES = 3;

  private Compare() {}

  /**
   * Write why a step or a child failed, in the words Python's workflow has for it.
   *
   * @param error What the workflow caught.
   * @return The cause's message. A failure that names its kind has the kind first, as in
   *     {@code LookupError: there is no model x}.
   */
  public static String reason(TemporalFailure error) {
    Throwable cause = error.getCause() == null ? error : error.getCause();
    if (cause instanceof ApplicationFailure) {
      ApplicationFailure said = (ApplicationFailure) cause;
      boolean named = said.getType() != null && !said.getType().isEmpty();
      return named ? said.getType() + ": " + said.getOriginalMessage() : said.getOriginalMessage();
    }
    return cause instanceof TemporalFailure ? ((TemporalFailure) cause).getOriginalMessage() : cause.getMessage();
  }

  /** What to compare: recorded turns, and the model to try on each of them. */
  public static final class Comparison {
    /** The other model's id. */
    public String model = "";

    /** The workflow that answered the post to take apart. */
    public String workflowId = "";

    /** The post to take apart. Without one, {@code turns} says which turns to use. */
    public int number;

    /** The turns to use, when no post is named. */
    public List<TurnFacts> turns = new ArrayList<>();

    /** How often each model gets each input. More often shows how much of a difference is chance. */
    public int times = 1;

    /** Make an empty comparison, for Temporal to fill in. */
    public Comparison() {}

    /**
     * Ask for the turns of one post to be tried on another model.
     *
     * @param model The other model's id.
     * @param workflowId The workflow that answered the post.
     * @param number The post's number.
     */
    public Comparison(String model, String workflowId, int number) {
      this.model = model;
      this.workflowId = workflowId;
      this.number = number;
    }
  }

  /** A recorded turn, and everything the models did with its input. */
  public static final class TurnTries {
    /** The turn. */
    public TurnFacts turn;

    /** Every try on its input, in the order they were made. */
    public List<Try> tries = new ArrayList<>();

    /** Make an empty entry, for Temporal to fill in. */
    public TurnTries() {}

    /**
     * Begin with a turn that nobody has tried yet.
     *
     * @param turn The turn.
     */
    public TurnTries(TurnFacts turn) {
      this.turn = turn;
    }
  }

  /** How far a comparison is, and what it found. */
  public static final class Report {
    /** The model that took the recorded steps. It gets every input again too, so both are measured alike. */
    public String current = "";

    /** The other model. */
    public String other = "";

    /** The turns, each with its tries. */
    public List<TurnTries> turns = new ArrayList<>();

    /** The sums of each model, the current one first. */
    public List<Summary> summaries = new ArrayList<>();

    /** How many tries are done. */
    public int done;

    /** How many tries there will be. */
    public int total;

    /** Whether the other model should replace the current one. */
    public boolean replace;

    /** The reason, for people to read. */
    public String why = "";

    /** Make an empty one, for its fields to be filled. */
    public Report() {}
  }
}
