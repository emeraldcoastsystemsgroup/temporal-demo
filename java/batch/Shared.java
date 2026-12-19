/*
 * What the batch workflows, worker and the dashboard share: `batch/shared.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package batch;

import blocks.Runner;
import blocks.Settings;
import java.nio.file.Path;

/** What the batch's workflows, its steps and its starter agree on. */
public final class Shared {
  /** The task queue the Python workers poll. A batch started there is carried out by Python. */
  public static final String PYTHON_TASK_QUEUE = "statements";

  /** The task queue batches and their statements run on for Java, and Java workers poll. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /**
   * Local files that stand in for outside systems. Not part of any workflow's state. Python's workers use the same;
   * the variable {@code BATCH_STATE} names another folder.
   */
  public static final Path STATE_DIR = Settings.state("batch");

  /** What the pretend mail service received, by batch: requests, and distinct statements sent. */
  public static final Path MAILBOX = STATE_DIR.resolve("mailbox.json");

  private Shared() {}

  /** The parent's input. */
  public static final class BatchRequest {
    /** The business key, also used as the workflow id. */
    public String batchId;

    /** How many statements to send. */
    public int count;

    /** How many statements may be open at a time, to protect whatever they call. */
    public int atOnce = 100;

    /** How long each pretend call takes. */
    public double stepSeconds = 0.3;

    /** Make an empty request, for the converter to fill. */
    public BatchRequest() {}

    /**
     * Make a request with the usual waits.
     *
     * @param batchId The business key.
     * @param count How many statements to send.
     * @param atOnce How many statements may be open at a time.
     */
    public BatchRequest(String batchId, int count, int atOnce) {
      this.batchId = batchId;
      this.count = count;
      this.atOnce = atOnce;
    }
  }

  /** A child's input: one customer's statement. */
  public static final class Statement {
    /** The batch the statement belongs to. */
    public String batchId;

    /** The statement's number in the batch, from 1. */
    public int number;

    /** How long each pretend call takes. */
    public double stepSeconds;

    /** Make an empty statement, for the converter to fill. */
    public Statement() {}

    /**
     * Make a statement.
     *
     * @param batchId The batch it belongs to.
     * @param number Its number in the batch.
     * @param stepSeconds How long each pretend call takes.
     */
    public Statement(String batchId, int number, double stepSeconds) {
      this.batchId = batchId;
      this.number = number;
      this.stepSeconds = stepSeconds;
    }
  }
}
