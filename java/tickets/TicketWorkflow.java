/*
 * A ticket that works on itself: the interface of `TicketWorkflow` in `tickets/workflow.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tickets;

import blocks.AsksAPerson;
import blocks.TakesMessages;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import tickets.Shared.Ticket;

/**
 * One ticket, from its opening to its end. The ticket system's news come as the signal {@code message}; a page can
 * answer its question with the update {@code decide}, and reads the question with the query {@code awaiting}.
 */
@WorkflowInterface
public interface TicketWorkflow extends AsksAPerson, TakesMessages {
  /**
   * Work on the ticket until it is fixed, closed by a person, or a person takes over.
   *
   * @param ticket The ticket.
   * @return How it ended, in one line.
   */
  @WorkflowMethod(name = "TicketWorkflow")
  String run(Ticket ticket);
}
