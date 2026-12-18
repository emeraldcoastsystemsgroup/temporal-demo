/*
 * The signal by which another system sends a workflow a message: `message` of `blocks/inbox.py`.
 *
 * A workflow's own interface extends this one. Its class keeps each message in an `Inbox`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import io.temporal.workflow.SignalMethod;

/** The name under which every workflow with an inbox is sent a message. */
public interface TakesMessages {
  /**
   * Take a message from another system.
   *
   * @param message The message. One whose id was seen before is ignored.
   */
  @SignalMethod(name = "message")
  void message(Inbox.Message message);
}
