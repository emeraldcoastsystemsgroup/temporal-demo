/*
 * The workflow that holds a whole conversation: the harness seen from outside. `ConversationWorkflow` of
 * `agent/workflows.py` in Java.
 *
 * It is the whole conversation, and every post is one activity, from the question to the response. What happens in
 * between is the harness's own business.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.Conversation;
import agent.Shared.Entry;
import agent.Shared.Outcome;
import agent.Shared.Post;
import agent.Shared.Step;
import blocks.Cancel;
import blocks.Human;
import blocks.Policy;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.CanceledFailure;
import io.temporal.failure.TemporalFailure;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.ContinueAsNewOptions;
import io.temporal.workflow.TimerOptions;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInit;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;

/** One conversation. Its fields are what the run holds; the harness remembers what was said to the model. */
public final class ConversationWorkflowImpl extends AsksPeople implements ConversationWorkflow {
  /** The longest one whole post may take, in seconds. */
  public static final int POST_SECONDS = 1800;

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
      if (!Workflow.await(idle, wait, () -> waiting != null)) {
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

  /** Answer one post. When it fails or is stopped, that is written in the conversation, which goes on. */
  private void answer(Post post) {
    stage = "answering post " + post.number;
    stopped = false;
    try {
      Outcome outcome = untilDecided(new Step(post, 1), this::step);
      log("assistant", outcome.response, post);
    } catch (ActivityFailure | CanceledFailure error) {
      if (!Cancel.isCancel(error)) { // this post failed; the conversation goes on
        Throwable cause = error.getCause() == null ? error : error.getCause();
        String message =
            cause instanceof TemporalFailure ? ((TemporalFailure) cause).getOriginalMessage() : cause.getMessage();
        log("error", message, post);
        return;
      }
      // What was cancelled can ask for nothing more in Java, so the harness is told apart from the cancel.
      Cancel.afterwards(() -> letGo(post));
      if (!stopped) { // not this post, but the whole conversation was cancelled
        throw Cancel.cancelled(error);
      }
      log(Shared.STOPPED, Shared.STOPPED_TEXT, post);
    }
  }

  /** Run one post as an activity. */
  private Outcome step(Step step) {
    String summary = "Post " + step.post.number + (step.answers.isEmpty() ? "" : ", continued");
    return Policy.steps(Activities.class, POST_SECONDS, summary).answerPost(step);
  }

  /** Add a line to the conversation: {@code user}, {@code assistant}, {@code error} or {@code stopped}. */
  private void log(String kind, String text, Post post) {
    conversation.log.add(new Entry(kind, text, post.number, post.model, post.harness));
  }

  @Override
  public int post(String text, String model, String harness) {
    String answers = model == null ? "" : model;
    String with = harness == null ? "" : harness;
    conversation.posts += 1;
    Post post = new Post(conversation.chat, conversation.posts, Text.strip(text));
    post.view = Shared.OUTSIDE;
    post.model = answers;
    post.harness = with;
    post.before = Shared.handedOver(conversation.log, with);
    waiting = post;
    log("user", post.text, post);
    return post.number;
  }

  @Override
  public void mayPost(String text, String model, String harness) {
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
