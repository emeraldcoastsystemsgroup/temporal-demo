/*
 * What n8n hands to the workflow, and what the workflow and its steps share: `n8n/shared.py` in Java.
 *
 * n8n starts the workflow with its own HTTP Request node (`python/n8n/trial-request.json`), on the task queue that the
 * webhook's request names in the header {@code X-Temporal-Task-Queue}, {@code n8n} when it names none. So the request
 * decides which language carries out the process: {@code n8n-java} hands it to the worker of this folder.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import blocks.Runner;

/** What the workflow and its steps agree on. */
public final class Shared {
  /** The task queue the Python worker polls. A process started there is carried out by Python. */
  public static final String PYTHON_TASK_QUEUE = "n8n";

  /** The task queue the Java worker polls. Created by the service on first use. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /** The workflow's name, as n8n's HTTP Request node names it. */
  public static final String WORKFLOW = "TrialRequestWorkflow";

  /** A trial worth more than this many dollars is told to the account manager as well. */
  public static final double MANAGER_ABOVE = 1000;

  /** How long the process waits after the device is reserved, as the n8n workflow did. */
  public static final int WAIT_SECONDS = 3;

  private Shared() {}

  /** A customer's request for a trial device, as the web shop sent it to n8n's webhook. */
  public static final class TrialRequest {
    /**
     * The request's id, which is also the workflow's. Each step's idempotency key begins with it, and n8n starts the
     * workflow with {@code USE_EXISTING}, so a request that is sent twice runs once.
     */
    public String reference;

    /** The customer's name. */
    public String name;

    /** The device. */
    public String item = "laptop";

    /** The device's value in dollars. */
    public double value;

    /** Make an empty one, for JSON to fill. */
    public TrialRequest() {}

    /**
     * Make one.
     *
     * @param reference The request's id, which is also the workflow's.
     * @param name The customer's name.
     * @param item The device.
     * @param value The device's value in dollars.
     */
    public TrialRequest(String reference, String name, String item, double value) {
      this.reference = reference;
      this.name = name;
      this.item = item;
      this.value = value;
    }
  }
}
