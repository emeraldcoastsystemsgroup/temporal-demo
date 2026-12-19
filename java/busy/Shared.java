/*
 * What the busy queues' workflows, workers and demonstrations agree on: `busy/shared.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package busy;

import blocks.Runner;
import blocks.Settings;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** The two kinds of work, their queues, and the values that travel. */
public final class Shared {
  /** The queue of each kind of work that the Python workers poll. A run started there is carried out by Python. */
  public static final Map<String, String> PYTHON_QUEUES = queues("");

  /** The queue of each kind of work for Java: Python's name with the language at its end. */
  public static final Map<String, String> QUEUES = queues(Runner.LANGUAGE);

  /** How long one job takes, in seconds. */
  public static final double JOB_SECONDS = 0.2;

  /** Where the partner's service listens, on this computer: a socket file in the project's folder. */
  public static final String PARTNER = "services/state/partner.sock";

  /**
   * A variable of the environment that names another socket file for the partner's service.
   *
   * <p>A test runs a partner of its own and names its file here. Without the variable the file is {@code PARTNER}, the
   * one
   * the Python workers use.
   */
  public static final String PARTNER_VARIABLE = "BUSY_PARTNER";

  private Shared() {}

  /**
   * Find the socket file of the partner's service.
   *
   * @return The file {@code BUSY_PARTNER} names, else {@code PARTNER} in the project's folder.
   */
  public static Path partner() {
    String named = System.getenv(PARTNER_VARIABLE);
    return named != null && !named.isEmpty() ? Paths.get(named) : Settings.ROOT.resolve(PARTNER);
  }

  private static Map<String, String> queues(String language) {
    Map<String, String> queues = new LinkedHashMap<>();
    queues.put("jobs", "busy-jobs" + language);
    queues.put("quotes", "busy-quotes" + language);
    return Collections.unmodifiableMap(queues);
  }

  /** A piece of work that only takes time. */
  public static final class Job {
    /** Whose job it is. A job is started with this as its fairness key, so the queue takes the customers in turns. */
    public String customer;

    /** The job's number among its customer's jobs. */
    public int number;

    /** Make an empty job, for the converter to fill. */
    public Job() {}

    /**
     * Make a job.
     *
     * @param customer Whose job it is.
     * @param number The job's number among its customer's jobs.
     */
    public Job(String customer, int number) {
      this.customer = customer;
      this.number = number;
    }
  }

  /** A price to ask the partner for. Its service takes only a few requests a second. */
  public static final class Quote {
    /** The batch of prices this one belongs to. */
    public String batch;

    /** The price's number in its batch. */
    public int number;

    /** Make an empty quote, for the converter to fill. */
    public Quote() {}

    /**
     * Make a quote.
     *
     * @param batch The batch of prices this one belongs to.
     * @param number The price's number in its batch.
     */
    public Quote(String batch, int number) {
      this.batch = batch;
      this.number = number;
    }
  }
}
