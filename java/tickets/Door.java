/*
 * Brings the news about a ticket to its workflow, and starts the workflow when there is none yet: the part of
 * `tickets/door.py` that a Java worker needs.
 *
 * Both are one request to Temporal (Signal-With-Start), so it does not matter which message comes first, whether one
 * comes twice, or how many senders there are: a ticket has one workflow.
 *
 * Reading what the ticket system delivers (`message_about`) stays in Python: only the receiver of the webhooks does
 * that, and it is a Python service.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tickets;

import blocks.Inbox.Message;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.temporal.api.enums.v1.WorkflowIdReusePolicy;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowExecutionAlreadyStarted;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowServiceException;
import java.util.LinkedHashMap;
import java.util.Map;
import tickets.Shared.Ticket;

/** The way a message about a ticket takes to the ticket's workflow. */
public final class Door {
  /** The name of the signal that carries a message. */
  public static final String SIGNAL = "message";

  private Door() {}

  /**
   * Make the message for a comment. Its id is the comment's own, so it counts once however it was found.
   *
   * @param written The comment, as the ticket system describes it.
   * @return The message.
   */
  public static Message comment(Map<?, ?> written) {
    Map<String, Object> said = new LinkedHashMap<>();
    said.put("by", ((Map<?, ?>) written.get("user")).get("login"));
    said.put("text", written.get("body"));
    return new Message("comment-" + written.get("id"), "comment", said);
  }

  /**
   * Read a ticket.
   *
   * @param issue The ticket, as the ticket system describes it.
   * @return What the workflow has to know.
   */
  public static Ticket ticketOf(Map<?, ?> issue) {
    return new Ticket(
        ((Number) issue.get("number")).intValue(),
        (String) issue.get("title"),
        (String) ((Map<?, ?>) issue.get("user")).get("login"),
        (String) issue.get("html_url"));
  }

  /**
   * Give a message to the ticket's workflow, and start it first when it does not run.
   *
   * @param client The connection to Temporal.
   * @param issue The ticket, as the ticket system describes it.
   * @param message The message.
   * @param queue The task queue to start the workflow on when it does not run: {@code Shared.QUEUE}, or the queue of
   * the
   *     worker that asks, when that worker was started for another one.
   * @return False when the workflow has ended: a ticket is worked on once.
   */
  public static boolean deliver(WorkflowClient client, Map<?, ?> issue, Message message, String queue) {
    Ticket ticket = ticketOf(issue);
    WorkflowOptions options =
        WorkflowOptions.newBuilder()
            .setWorkflowId(Shared.workflowId(ticket.number))
            .setTaskQueue(queue)
            .setWorkflowIdReusePolicy(WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE)
            .setStaticSummary("#" + ticket.number + " " + ticket.title)
            .build();
    try {
      client
          .newUntypedWorkflowStub(Shared.WORKFLOW, options)
          .signalWithStart(SIGNAL, new Object[] {message}, new Object[] {ticket});
    } catch (WorkflowExecutionAlreadyStarted ended) {
      return false;
    } catch (WorkflowServiceException refused) {
      Throwable cause = refused.getCause();
      boolean ended =
          cause instanceof StatusRuntimeException
              && ((StatusRuntimeException) cause).getStatus().getCode() == Status.Code.ALREADY_EXISTS;
      if (!ended) {
        throw refused;
      }
      return false;
    }
    return true;
  }
}
