/*
 * Messages from other systems, each counted once, kept until the workflow asks for them: `blocks/inbox.py` in Java.
 *
 * A workflow's interface extends `TakesMessages`, its class has an `Inbox` and hands each message to `keep`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import io.temporal.workflow.TimerOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/** What a workflow has received and not taken yet. */
public final class Inbox {
  /** Make one for a run of a workflow, with no message kept yet. */
  public Inbox() {}

  /** Something another system has to say. */
  public static final class Message {
    /** The sender's id for the message, the same when it sends the message again. */
    public String id;

    /** What the message is about, such as {@code delivered}. */
    public String kind;

    /** What it says. */
    public Map<String, Object> data = new LinkedHashMap<>();

    /** Make an empty message, for the converter to fill. */
    public Message() {}

    /**
     * Make a message.
     *
     * @param id The sender's id for it.
     * @param kind What it is about.
     * @param data What it says.
     */
    public Message(String id, String kind, Map<String, Object> data) {
      this.id = id;
      this.kind = kind;
      this.data = data;
    }
  }

  private final Map<String, Deque<Message>> messages = new HashMap<>();
  private final Set<String> seen = new HashSet<>();

  /**
   * Keep a message from another system until the workflow asks for it.
   *
   * @param message The message. One whose id was seen before is ignored.
   */
  public void keep(Message message) {
    if (seen.add(message.id)) {
      messages.computeIfAbsent(message.kind, unused -> new ArrayDeque<>()).addLast(message);
    }
  }

  /**
   * Wait for the oldest message of one kind that nobody has taken yet.
   *
   * @param kind The kind of message, such as {@code delivered}.
   * @param timeout How long to wait.
   * @param summary The label of the wait in the Web UI.
   * @return The message, or null when none came in time.
   */
  public Message receive(String kind, Duration timeout, String summary) {
    TimerOptions deadline = TimerOptions.newBuilder().setSummary(summary).build();
    boolean came = Workflow.await(timeout, deadline, () -> has(kind));
    return came ? messages.get(kind).removeFirst() : null;
  }

  /**
   * Say whether a message of one kind waits to be taken.
   *
   * @param kind The kind of message.
   * @return True when there is one.
   */
  public boolean has(String kind) {
    Deque<Message> waiting = messages.get(kind);
    return waiting != null && !waiting.isEmpty();
  }
}
