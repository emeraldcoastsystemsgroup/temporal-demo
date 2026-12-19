/*
 * The workflow that holds a whole conversation: `ConversationWorkflow` of `agent/workflows.py` in Java.
 *
 * A person's post arrives by the update `post`; the conversation starts a child `PostWorkflow` for it, waits for the
 * answer, and keeps what the model has read so far for the next post. The update `stop` cancels the child.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.Conversation;
import agent.Shared.Entry;
import agent.Shared.Post;
import agent.Shared.Reply;
import blocks.Cancel;
import blocks.Human;
import blocks.Policy;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.api.enums.v1.WorkflowIdReusePolicy;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.CanceledFailure;
import io.temporal.failure.ChildWorkflowFailure;
import io.temporal.failure.TemporalFailure;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.ContinueAsNewOptions;
import io.temporal.workflow.TimerOptions;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInit;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** One conversation. Its fields are what the run holds. */
public final class ConversationWorkflowImpl implements ConversationWorkflow {
  /** How many lines of the conversation the next run of its workflow starts with. */
  public static final int KEEP_ENTRIES = 200;

  private final Conversation conversation;

  /** The post that is waiting for its answer, or being answered. */
  private Post waiting;

  /** The answering of that post, which the update {@code stop} can cancel by itself. */
  private CancellationScope answering;

  private boolean stopped;
  private String stage = "waiting for a post";

  /**
   * Start with what the conversation remembers. A post can arrive together with the start, and finds it here.
   *
   * @param conversation The posts so far. Empty for a new conversation.
   */
  @WorkflowInit
  public ConversationWorkflowImpl(Conversation conversation) {
    this.conversation = conversation;
  }

  @Override
  public String run(Conversation started) {
    Duration idle = Duration.ofSeconds(conversation.idleTimeoutSeconds);
    TimerOptions wait = TimerOptions.newBuilder().setSummary("Wait for the next post").build();
    while (true) {
      // A post that is here already needs no wait: Python's wait returns at once then, and starts no timer.
      if (waiting == null && !Workflow.await(idle, wait, () -> waiting != null)) {
        stage = "ended";
        return "ended after " + conversation.posts + " posts";
      }
      Post post = waiting;
      answering = Workflow.newCancellationScope(() -> answer(post));
      answering.run();
      waiting = null;
      answering = null;
      stage = "waiting for a post";
      if (Workflow.getInfo().isContinueAsNewSuggested()) { // a long history starts afresh, with the same memory
        Workflow.await(Workflow::isEveryHandlerFinished);
        int most = conversation.log.size();
        conversation.log = new ArrayList<>(conversation.log.subList(Math.max(0, most - KEEP_ENTRIES), most));
        Workflow.continueAsNew(ContinueAsNewOptions.newBuilder().setMemo(memo()).build(), conversation);
      }
    }
  }

  /**
   * Hand the run's memo to the next run: its title, for the list of conversations, and the task queue of its steps
   * where it names one ({@code blocks.Policy}). Python's next run keeps the memo; Java's SDK would start it with none.
   *
   * @return The memo's entries that this run has.
   */
  private static Map<String, Object> memo() {
    Map<String, Object> kept = new LinkedHashMap<>();
    for (String name : new String[] {Start.TITLE, Policy.STEPS_QUEUE}) {
      Object value = Workflow.getMemo(name, String.class);
      if (value != null) {
        kept.put(name, value);
      }
    }
    return kept;
  }

  /** Answer one post with its own workflow. When it fails or is stopped, that is written in the conversation. */
  private void answer(Post post) {
    stage = "answering post " + post.number;
    stopped = false;
    // A child starts with the parent close policy and the id reuse Python sends, and a memo of its own: it is told
    // too where this run's steps are asked for (`blocks.Policy`).
    ChildWorkflowOptions.Builder options =
        ChildWorkflowOptions.newBuilder()
            .setWorkflowId(post.id())
            .setParentClosePolicy(ParentClosePolicy.PARENT_CLOSE_POLICY_TERMINATE)
            .setWorkflowIdReusePolicy(WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE)
            .setStaticSummary("Post " + post.number);
    String elsewhere = Policy.stepsQueue();
    if (elsewhere != null) {
      options.setMemo(Collections.singletonMap(Policy.STEPS_QUEUE, (Object) elsewhere));
    }
    Reply reply;
    try {
      reply = Workflow.newChildWorkflowStub(PostWorkflow.class, options.build()).run(post);
    } catch (ChildWorkflowFailure | CanceledFailure error) {
      if (!Cancel.isCancel(error)) { // this post failed; the conversation goes on
        log("error", reason(error), post);
        return;
      }
      if (!stopped) { // not this post, but the whole conversation was cancelled
        throw Cancel.cancelled(error);
      }
      log(Shared.STOPPED, Shared.STOPPED_TEXT, post);
      return;
    }
    conversation.context = reply.context;
    log("assistant", reply.text, post);
  }

  /** Add a line to the conversation: {@code user}, {@code assistant}, {@code error} or {@code stopped}. */
  private void log(String kind, String text, Post post) {
    conversation.log.add(new Entry(kind, text, post.number, post.model));
  }

  /** Find the words of the failure that ended a post: the innermost cause that says something. */
  private static String reason(Throwable error) {
    Throwable found = error;
    for (Throwable cause = error.getCause(); cause != null && !words(cause).isEmpty(); cause = cause.getCause()) {
      found = cause;
      if (cause.getCause() == cause) {
        break;
      }
    }
    return words(found);
  }

  /** Write a failure as Python's {@code str()} writes it: an application failure with its type in front. */
  private static String words(Throwable error) {
    String said =
        error instanceof TemporalFailure ? ((TemporalFailure) error).getOriginalMessage() : error.getMessage();
    said = said == null ? "" : said;
    String type = error instanceof ApplicationFailure ? ((ApplicationFailure) error).getType() : "";
    return type == null || type.isEmpty() ? said : type + ": " + said;
  }

  @Override
  public int post(String text, String model) {
    conversation.posts += 1;
    waiting = new Post(conversation.chat, conversation.posts, Text.strip(text), model == null ? "" : model,
        conversation.context);
    log("user", waiting.text, waiting);
    return waiting.number;
  }

  @Override
  public void mayPost(String text, String model) {
    if (text == null || Text.strip(text).isEmpty()) {
      throw ApplicationFailure.newFailure("write something first", Human.REFUSED);
    }
    if (waiting != null) {
      throw ApplicationFailure.newFailure("the agent is still answering the last post", Human.REFUSED);
    }
  }

  @Override
  public int stop() {
    stopped = true;
    answering.cancel();
    return conversation.posts;
  }

  @Override
  public void mayStop() {
    if (answering == null) {
      throw ApplicationFailure.newFailure("no post is being answered", Human.REFUSED);
    }
  }

  @Override
  public String stage() {
    return stage;
  }

  @Override
  public Map<String, Object> state() {
    Map<String, Object> state = new LinkedHashMap<>();
    state.put("posts", conversation.posts);
    state.put("busy", waiting != null);
    state.put("log", conversation.log);
    return state;
  }
}
