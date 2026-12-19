/*
 * What the tries of a comparison add up to. Plain code and simple statistics: no model is asked.
 * The part of `agent/analysis.py` that the comparing workflow and its steps use, in Java.
 *
 * One choice of a model is chance. Many choices show a pattern, and Temporal keeps them all. With each share goes the
 * least it can be expected to be, so that three out of three does not look like certainty.
 *
 * The counts of actions and the findings about a post's time are only shown on the pages, which read them in Python.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.History.Said;
import blocks.Numbers;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/** The sums of a comparison, and the rule that decides it. */
public final class Analysis {
  /** How many standard deviations "at least" stands for: 95 % confidence. */
  public static final double CONFIDENCE = 1.96;

  /** A model is not chosen on fewer tries than this. */
  public static final int ENOUGH = 20;

  /** Nor when it needs more than this share of the current one's time. */
  public static final double FASTER = 0.8;

  /**
   * Some servers send a tool call in one piece. An answer written in fewer seconds than this says nothing about speed.
   */
  public static final double STREAMED = 0.05;

  private Analysis() {}

  /** One answer of a model to a recorded input. {@code same} is yes, no, or empty when it did not answer. */
  public static final class Try {
    /** The model's id. */
    public String model = "";

    /** The action it chose. */
    public String action = "";

    /** Its choice in one line, as the pages show it. */
    public String shown = "";

    /** Its choice with all it was given, to compare or to judge. */
    public String full = "";

    /** Whether it is the recorded step: yes, no, or empty when only somebody who can read can tell. */
    public String same = "";

    /** The reason for {@code same}. */
    public String why = "";

    /** How many seconds its first word took. */
    public double first;

    /** How many seconds the whole answer took. */
    public double seconds;

    /** How many tokens it read. */
    public int tokensIn;

    /** How many tokens it wrote. */
    public int tokensOut;

    /** What went wrong, when it did not answer. */
    public String error = "";

    /** Make an empty try, for Temporal to fill in. */
    public Try() {}

    /**
     * Make a try that has not been answered yet.
     *
     * @param model The model's id.
     */
    public Try(String model) {
      this.model = model;
    }
  }

  /** What all tries of one model add up to. */
  public static final class Summary {
    /** The model's id. */
    public String model = "";

    /** How many tries it had. */
    public int tries;

    /** How many of them took the recorded step. */
    public int same;

    /** How many of them got no answer. */
    public int failed;

    /** The smallest share of the same step that the counts allow, with 95 % confidence. */
    public double atLeast;

    /** The median of the seconds its first word took. */
    public double first;

    /** The median of the seconds a whole answer took. */
    public double seconds;

    /** How fast it writes. */
    public double tokensPerSecond;

    /** Make an empty one, for its fields to be filled. */
    public Summary() {}

    /**
     * Work out the share of tries that took the recorded step.
     *
     * @return The share, from 0 to 1.
     */
    public double share() {
      return tries == 0 ? 0.0 : (double) same / tries;
    }
  }

  /** Whether another model should replace the current one, and why. */
  public static final class Choice {
    /** Whether it should. */
    public boolean replace;

    /** The reason, for people to read. */
    public String why = "";

    /**
     * Make a decision.
     *
     * @param replace Whether the other model should replace the current one.
     * @param why The reason.
     */
    public Choice(boolean replace, String why) {
      this.replace = replace;
      this.why = why;
    }
  }

  /**
   * Find the smallest share that the counts allow, with 95 % confidence (Wilson's lower bound).
   *
   * @param hits How often it happened.
   * @param tries How often it could have.
   * @return The share: 0.44 for 3 of 3, 0.84 for 20 of 20.
   */
  public static double atLeast(int hits, int tries) {
    if (tries == 0) {
      return 0.0;
    }
    double share = (double) hits / tries;
    double square = CONFIDENCE * CONFIDENCE;
    double middle = share + square / (2 * tries);
    double spread = CONFIDENCE * Math.sqrt(share * (1 - share) / tries + square / (4L * tries * tries));
    return Math.max(0.0, (middle - spread) / (1 + square / tries));
  }

  /**
   * Compare two choices with plain code, as far as that goes.
   *
   * @param recorded What the model chose then.
   * @param other What a model chose now.
   * @return True when they are the same, false when they are different actions. Null when the action is the same and
   *     what it was given differs, such as two answers in other words: somebody who can read has to decide.
   */
  public static Boolean matches(Said recorded, Said other) {
    if (recorded.full().equals(other.full())) {
      return Boolean.TRUE;
    }
    return recorded.action().equals(other.action()) ? null : Boolean.FALSE;
  }

  /**
   * Add up the tries of one model.
   *
   * @param model The model's id.
   * @param tries Every try; those of other models are left out.
   * @return The sums and the medians.
   */
  public static Summary summarise(String model, List<Try> tries) {
    Summary summary = new Summary();
    summary.model = model;
    List<Double> firsts = new ArrayList<>();
    List<Double> wholes = new ArrayList<>();
    List<Double> writing = new ArrayList<>();
    long written = 0;
    for (Try one : tries) {
      if (!one.model.equals(model)) {
        continue;
      }
      summary.tries++;
      summary.same += one.same.equals("yes") ? 1 : 0;
      if (!one.error.isEmpty()) {
        summary.failed++;
        continue;
      }
      firsts.add(one.first);
      wholes.add(one.seconds);
      if (one.seconds - one.first >= STREAMED) {
        writing.add(one.seconds - one.first);
        written += one.tokensOut;
      }
    }
    summary.atLeast = atLeast(summary.same, summary.tries);
    summary.first = median(firsts);
    summary.seconds = median(wholes);
    summary.tokensPerSecond = writing.isEmpty() ? 0.0 : written / total(writing);
    return summary;
  }

  /**
   * Decide whether another model should replace the current one.
   *
   * <p>The current model does not always repeat itself either. So the other one is not measured against perfection,
   * but against how often the current one takes the same step again.
   *
   * @param current The current model's sums.
   * @param other The other model's sums, over the same inputs.
   * @param names What people call each model.
   * @return The decision and its reason.
   */
  public static Choice choose(Summary current, Summary other, Map<String, String> names) {
    String self = names.getOrDefault(current.model, current.model);
    String that = names.getOrDefault(other.model, other.model);
    String time = that + " needs " + seconds(other.seconds) + " s a turn, " + self + " " + seconds(current.seconds)
        + " s";
    String repeats = self + " itself " + current.same + " of " + current.tries;
    String steps = that + " took the same step " + other.same + " of " + other.tries + " times, " + repeats;
    if (Math.min(current.tries, other.tries) < ENOUGH) {
      String soFar = "Too few tries to decide: " + other.tries + " of " + ENOUGH + ". So far ";
      return new Choice(false, soFar + steps + ", and " + time + ".");
    }
    if (other.share() < current.share()) {
      return new Choice(false, "Keep " + self + ": " + steps + ".");
    }
    if (other.seconds > current.seconds * FASTER) {
      String saved = Numbers.fixed((1 - FASTER) * 100, 0, false) + "%";
      return new Choice(
          false, "Keep " + self + ": " + steps + ", but the time saved is under " + saved + " (" + time + ").");
    }
    return new Choice(true, "Use " + that + ": " + steps + ", and " + time + ".");
  }

  /** Write seconds with two digits after the point. */
  private static String seconds(double seconds) {
    return Numbers.fixed(seconds, 2, false);
  }

  /** Find the middle value, as Python's {@code statistics.median} does. No values give zero. */
  private static double median(List<Double> values) {
    if (values.isEmpty()) {
      return 0.0;
    }
    List<Double> ordered = new ArrayList<>(values);
    Collections.sort(ordered);
    int middle = ordered.size() / 2;
    return ordered.size() % 2 == 1 ? ordered.get(middle) : (ordered.get(middle - 1) + ordered.get(middle)) / 2;
  }

  /** Add up, as Python's {@code sum} does: without the small errors that adding one by one leaves. */
  private static double total(List<Double> values) {
    double[] plain = new double[values.size()];
    for (int place = 0; place < plain.length; place++) {
      plain[place] = values.get(place);
    }
    return Numbers.total(plain);
  }
}
