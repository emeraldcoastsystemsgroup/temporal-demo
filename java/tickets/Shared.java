/*
 * What the ticket workflow, its worker and the sweep agree on: `tickets/shared.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tickets;

import blocks.Runner;

/** The names of the tickets' work in Temporal and in the ticket system, and a ticket as the workflow knows it. */
public final class Shared {
  /** The task queue of the Java workers of the tickets: Python's name, with Java's ending. */
  public static final String QUEUE = "tickets" + Runner.LANGUAGE;

  /** The name of a ticket's workflow in Temporal. */
  public static final String WORKFLOW = "TicketWorkflow";

  /** The name of the sweep's workflow in Temporal. */
  public static final String SWEEP = "SweepWorkflow";

  /** The account that the workflow works with. What it writes is not an answer to it. */
  public static final String ROBOT = "temporal";

  /** Whose project the tickets belong to. */
  public static final String OWNER = "demo";

  /** The project's name. */
  public static final String PROJECT = "checkout";

  /** The label of a ticket in which the workflow waits for somebody. */
  public static final String WAITING = "waiting for an answer";

  /** The label of a ticket that cannot wait long. The workflow reads it. */
  public static final String URGENT = "urgent";

  /** The label of a ticket that the workflow has handed over. */
  public static final String NEEDS_PERSON = "needs a person";

  /**
   * The variable of the environment that names what a ticket's Workflow ID begins with. A test names its own, as the
   * Python tests replace {@code workflow_id}. Without it that is {@code ticket-checkout}.
   */
  public static final String ID_VARIABLE = "TICKETS_WORKFLOW_ID";

  private Shared() {}

  /** One ticket, as it was when the workflow heard of it. */
  public static final class Ticket {
    /** The ticket's number in its project. */
    public int number;

    /** Its title. */
    public String title;

    /** Who opened it. */
    public String by;

    /** Where people read it. */
    public String url;

    /** Make an empty ticket, for the converter to fill. */
    public Ticket() {}

    /**
     * Make a ticket.
     *
     * @param number The ticket's number in its project.
     * @param title Its title.
     * @param by Who opened it.
     * @param url Where people read it.
     */
    public Ticket(int number, String title, String by, String url) {
      this.number = number;
      this.title = title;
      this.by = by;
      this.url = url;
    }
  }

  /**
   * Name a ticket's workflow. The same ticket always has the same one, so it can have only one at a time.
   *
   * @param number The ticket's number.
   * @return The Workflow ID.
   */
  public static String workflowId(int number) {
    String named = System.getenv(ID_VARIABLE);
    return (named == null || named.isEmpty() ? "ticket-" + PROJECT : named) + "-" + number;
  }

}
