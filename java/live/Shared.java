/*
 * What the Live code page, its workers and its tests agree on: `live/shared.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import blocks.Runner;
import blocks.Settings;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The programs of the page, and the values their steps hand to each other. */
public final class Shared {
  /** How long each pretend call of an order takes: long enough to press a button in the middle of it. */
  public static final double STEP_SECONDS = 4.0;

  /**
   * How long one decision of a workflow's code may take. Temporal tries a decision that failed again after this time,
   * so it is also how soon a workflow notices that its code was repaired. The default is 10 s.
   */
  public static final Duration TASK_TIMEOUT = Duration.ofSeconds(2);

  /**
   * The variable of the environment that says how long a step of a release or an incident takes at least, in seconds.
   * A test sets it to 0, as the Python tests set {@code steps.LEAST_SECONDS}.
   */
  public static final String LEAST_SECONDS_VARIABLE = "LIVE_LEAST_SECONDS";

  /**
   * The variable of the environment that names the settings the tests of a release run with, as {@code NAME=value} with
   * commas between them. A test leaves one out, as the Python tests replace {@code steps.TEST_SETTINGS}.
   */
  public static final String TEST_SETTINGS_VARIABLE = "LIVE_TEST_SETTINGS";

  /**
   * The variable of the environment that names the Python which has the checkout service ({@code
   * services/checkout.py}), for a release's tests and its review. Without it that is the project's own, {@code
   * .venv/bin/python}.
   */
  public static final String PYTHON_VARIABLE = "LIVE_PYTHON";

  /** The programs, by name. */
  public static final Map<String, Program> PROGRAMS = programs();

  private Shared() {}

  /** One workflow that the page can show. Each has workers and a queue of its own, so a broken edit stays there. */
  public static final class Program {
    /** The program's short name: {@code order}, {@code release} or {@code incident}. */
    public final String name;

    /** The workflow's name in Temporal. */
    public final String workflow;

    Program(String name, String workflow) {
      this.name = name;
      this.workflow = workflow;
    }

    /**
     * Name the task queue of the Python workers of this program.
     *
     * @return The queue, such as {@code live-order}.
     */
    public String pythonQueue() {
      return "live-" + name;
    }

    /**
     * Name the task queue of its Java workers.
     *
     * @return The queue, such as {@code live-order-java}.
     */
    public String queue() {
      return pythonQueue() + Runner.LANGUAGE;
    }

    /**
     * Find the file with the workflow's code in Java: the one a line number of the query {@code code_line} belongs to.
     *
     * @return The file, such as {@code java/live/ReleaseWorkflowImpl.java}.
     */
    public Path path() {
      return Settings.ROOT.resolve("java").resolve("live").resolve(workflow + "Impl.java");
    }
  }

  private static Map<String, Program> programs() {
    Map<String, Program> programs = new LinkedHashMap<>();
    programs.put("order", new Program("order", "LiveOrderWorkflow"));
    programs.put("release", new Program("release", "ReleaseWorkflow"));
    programs.put("incident", new Program("incident", "IncidentWorkflow"));
    return Collections.unmodifiableMap(programs);
  }

  /** One version of the service, and how it got into production. */
  public static final class Release {
    /** The version, such as 1.4.1. */
    public String version;

    /** When, in Unix seconds. */
    public double at;

    /** Who released it, such as "the pipeline". */
    public String by;

    /** Make an empty release, for the converter to fill. */
    public Release() {}

    /**
     * Make a release.
     *
     * @param version The version.
     * @param at When, in Unix seconds.
     * @param by Who released it.
     */
    public Release(String version, double at, String by) {
      this.version = version;
      this.at = at;
      this.by = by;
    }
  }

  /** What is known about an incident. Fixed steps collect it, so a model never goes looking by itself. */
  public static final class Evidence {
    /** The service's last lines, each different one once. */
    public List<String> log = new ArrayList<>();

    /** The releases that were not taken back, newest first. The first one runs now. */
    public List<Release> releases = new ArrayList<>();

    /** The fixes that did not help. */
    public List<String> tried = new ArrayList<>();

    /** Make empty evidence, for the converter to fill. */
    public Evidence() {}

    /**
     * Make the evidence of an incident.
     *
     * @param log The service's last lines.
     * @param releases The releases, newest first.
     * @param tried The fixes that did not help.
     */
    public Evidence(List<String> log, List<Release> releases, List<String> tried) {
      this.log = log;
      this.releases = releases;
      this.tried = tried;
    }
  }

  /** What a model recommends about an incident. It is words, not an action. */
  public static final class Advice {
    /** The most likely cause, in one sentence. */
    public String cause;

    /** The line of the evidence that the model bases it on. */
    public String quote;

    /** The fix it recommends: one of {@code live.Advice.FIXES}. */
    public String fix;

    /** Make empty advice, for the converter to fill. */
    public Advice() {}

    /**
     * Make a piece of advice.
     *
     * @param cause The most likely cause.
     * @param quote The line of the evidence that shows it.
     * @param fix The fix.
     */
    public Advice(String cause, String quote, String fix) {
      this.cause = cause;
      this.quote = quote;
      this.fix = fix;
    }
  }

  /** What a model says about a change before it is released. */
  public static final class Review {
    /** {@code low} or {@code high}. */
    public String risk;

    /** One sentence of advice. */
    public String advice;

    /** Make an empty review, for the converter to fill. */
    public Review() {}

    /**
     * Make a review.
     *
     * @param risk {@code low} or {@code high}.
     * @param advice One sentence of advice.
     */
    public Review(String risk, String advice) {
      this.risk = risk;
      this.advice = advice;
    }
  }
}
