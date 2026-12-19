/*
 * Read back what Temporal stored while the agent answered a post: each model call, each tool, each wait for a person.
 * `agent/history.py` in Java.
 *
 * A post is one workflow, `PostWorkflow`, so its history is all about it. Each `call_model` activity has the model's
 * answer and how long it took, each tool's activity what came back, and the next model call's input the tools' results
 * as the model got them, a person's refusal included. The context itself is kept in `Blobs`; the history has the
 * reference, and `turns` reads it back.
 *
 * Every value is read through the client's converter, so an encrypted history reads the same. A finished post cannot
 * change any more, so it is read once and kept.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.ModelCall;
import agent.Shared.ModelReply;
import agent.Shared.ModelRequest;
import agent.Shared.Post;
import agent.Shared.ToolCall;
import agent.Shared.ToolRequest;
import agent.Shared.ToolUse;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.temporal.api.common.v1.Payload;
import io.temporal.api.history.v1.ActivityTaskCanceledEventAttributes;
import io.temporal.api.history.v1.ActivityTaskCompletedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskFailedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskScheduledEventAttributes;
import io.temporal.api.history.v1.ActivityTaskStartedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskTimedOutEventAttributes;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.history.v1.WorkflowExecutionStartedEventAttributes;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowNotFoundException;
import io.temporal.common.converter.DataConverter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Stream;

/** A post as Temporal recorded it, and the model calls it was made of. */
public final class History {
  /** How {@code blocks.Human} labels the timer of a person's decision. */
  public static final String PERSON = "deadline for: ";

  /** The activity of one model call. Every other activity of a post is a tool. */
  public static final String MODEL = "call_model";

  /** How many finished posts are kept in memory. */
  public static final int MOST_KEPT = 200;

  /** The events that end a workflow, by their names in the protocol. */
  public static final List<String> CLOSED = Collections.unmodifiableList(Arrays.asList(
      "workflow_execution_completed_event_attributes",
      "workflow_execution_failed_event_attributes",
      "workflow_execution_canceled_event_attributes",
      "workflow_execution_terminated_event_attributes",
      "workflow_execution_timed_out_event_attributes",
      "workflow_execution_continued_as_new_event_attributes"));

  /** Finished posts, by workflow and number, the oldest first. */
  private static final Map<String, PostRecord> KEPT = new LinkedHashMap<>();

  private History() {}

  /** One activity of a post: a model call or a tool. Times are Unix seconds. */
  public static final class Activity {
    /** The label the workflow gave the step. */
    public String label = "";

    /** The step's name in Temporal. */
    public String name = "";

    /** When the workflow asked for it. */
    public double scheduled;

    /** When a worker began its last attempt, or null before the first one. */
    public Double started;

    /** When it ended, or null while it runs. */
    public Double ended;

    /** How many attempts it has had. */
    public int attempts = 1;

    /** Its input: a {@code ModelRequest} for a model call, a {@code ToolRequest} for a tool. */
    public Object asked;

    /** What a model call answered. */
    public ModelReply reply;

    /** What a tool gave. */
    public ToolUse used;

    /** Why it failed, when it did. */
    public String failure = "";

    /** Make an empty one, for its fields to be filled. */
    public Activity() {}
  }

  /** A time during which a person had to decide. */
  public static final class Wait {
    /** When the question was asked, in Unix seconds. */
    public double began;

    /** When it was answered or given up, or null while it is open. */
    public Double ended;

    /** Make an empty one, for its fields to be filled. */
    public Wait() {}
  }

  /** Everything Temporal has about one post. */
  public static final class PostRecord {
    /** The post's workflow, {@code post-<chat>-<number>}. */
    public String workflowId = "";

    /** The post's number. */
    public int number;

    /** What the person wrote. */
    public String text = "";

    /** When the post began, in Unix seconds. */
    public double began;

    /** When it ended, or null while it is being answered. */
    public Double ended;

    /** Its activities, oldest first. */
    public List<Activity> activities = new ArrayList<>();

    /** The times a person had to decide. */
    public List<Wait> waits = new ArrayList<>();

    /** The model that was asked to answer it. */
    public String model = "";

    /** running, completed, failed, canceled, terminated or timed_out. */
    public String status = "running";

    /** Make an empty one, for its fields to be filled. */
    public PostRecord() {}

    /**
     * List every call of the model that finished, in order.
     *
     * @return The calls.
     */
    public List<ModelCall> calls() {
      List<ModelCall> calls = new ArrayList<>();
      for (Activity activity : activities) {
        if (activity.reply != null && activity.reply.call != null) {
          calls.add(activity.reply.call);
        }
      }
      return calls;
    }

    /**
     * List every tool the model used, as the model got its result, a person's refusal included, in order.
     *
     * <p>The results that a later model call was given are the ones it read. A tool after the last model call has its
     * own activity's result.
     *
     * @return The tools.
     */
    public List<ToolUse> tools() {
      List<ToolUse> given = new ArrayList<>();
      int last = -1;
      for (int place = 0; place < activities.size(); place++) {
        Activity activity = activities.get(place);
        if (activity.asked instanceof ModelRequest) {
          given.addAll(((ModelRequest) activity.asked).results);
        }
        if (activity.name.equals(MODEL)) {
          last = place;
        }
      }
      for (Activity activity : activities.subList(last + 1, activities.size())) {
        if (activity.used != null) {
          given.add(activity.used);
        }
      }
      return given;
    }
  }

  /** What a model answered to one input: text, tools it wants to use, or both. */
  public static final class Said {
    /** What it wrote in words. */
    public String text = "";

    /** The tools it asked for. */
    public List<ToolCall> tools = new ArrayList<>();

    /**
     * Make an answer.
     *
     * @param text What the model wrote in words.
     * @param tools The tools it asked for.
     */
    public Said(String text, List<ToolCall> tools) {
      this.text = text;
      this.tools = tools;
    }

    /**
     * Say what it chose to do.
     *
     * @return The actions of its tools, or {@code answer}.
     */
    public String action() {
      List<String> actions = new ArrayList<>();
      for (ToolCall tool : tools) {
        String[] plain = Actions.plain(tool.name, tool.arguments);
        actions.add(Actions.actionOf(plain[0], plain[1]));
      }
      String chosen = String.join(" and ", actions);
      return chosen.isEmpty() ? Actions.ANSWER : chosen;
    }

    /**
     * Give the choice in one line.
     *
     * @return The inputs of its tools, or its words.
     */
    public String shown() {
      List<String> inputs = new ArrayList<>();
      for (ToolCall tool : tools) {
        inputs.add(Actions.plain(tool.name, tool.arguments)[1]);
      }
      String line = String.join("; ", inputs);
      return line.isEmpty() ? text : line;
    }

    /**
     * Give the choice with all it was given, to compare or to judge.
     *
     * @return Each tool with its arguments in a fixed order, or its words.
     */
    public String full() {
      List<String> calls = new ArrayList<>();
      for (ToolCall tool : tools) {
        calls.add(tool.name + " " + sorted(tool.arguments));
      }
      String all = String.join("\n", calls);
      return all.isEmpty() ? text : all;
    }
  }

  /** One call of the model as it was: its whole input, and what the model chose. */
  public static final class Turn {
    /** Which call of its post it is, counted from 1. */
    public int number;

    /** The request the model was sent. */
    public Map<String, Object> request;

    /** What the model chose. */
    public Said said;

    /** How long the call took, or null when the record does not say. */
    public ModelCall call;

    /** Make an empty one, for its fields to be filled. */
    public Turn() {}
  }

  /**
   * Read one post from its workflow's history.
   *
   * @param client The connection to Temporal.
   * @param workflowId The post's workflow, {@code post-<chat>-<number>}.
   * @param number The post's number.
   * @return The post. One that is still being answered has an open end.
   * @throws RuntimeException Temporal has no such workflow: {@code notFound} says yes to it.
   */
  public static PostRecord readPost(WorkflowClient client, String workflowId, int number) {
    String key = number + " " + workflowId;
    synchronized (KEPT) {
      if (KEPT.containsKey(key)) {
        return KEPT.get(key);
      }
    }
    PostRecord post = new PostRecord();
    post.workflowId = workflowId;
    post.number = number;
    Reader reader = new Reader(client.getOptions().getDataConverter(), post);
    try (Stream<HistoryEvent> events = client.streamHistory(workflowId)) {
      for (Iterator<HistoryEvent> each = events.iterator(); each.hasNext(); ) {
        reader.take(each.next());
      }
    }
    if (post.ended != null && post.ended != 0) {
      synchronized (KEPT) {
        while (KEPT.size() >= MOST_KEPT) {
          KEPT.remove(KEPT.keySet().iterator().next());
        }
        KEPT.put(key, post);
      }
    }
    return post;
  }

  /**
   * Say whether an error means that Temporal has no such workflow, or has removed it.
   *
   * @param error What reading a history raised.
   * @return True when the workflow is not there.
   */
  public static boolean notFound(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      boolean said =
          cause instanceof StatusRuntimeException
              && ((StatusRuntimeException) cause).getStatus().getCode() == Status.Code.NOT_FOUND;
      if (said || cause instanceof WorkflowNotFoundException) {
        return true;
      }
      if (cause.getCause() == cause) {
        break;
      }
    }
    return false;
  }

  /**
   * List the model calls of a post, each with the exact request it sent, read back from {@code Blobs}.
   *
   * @param post The post.
   * @return The turns, oldest first. A call whose request is no longer kept is left out.
   */
  public static List<Turn> turns(PostRecord post) {
    List<Turn> found = new ArrayList<>();
    for (Activity activity : post.activities) {
      ModelReply reply = activity.reply;
      if (reply == null || reply.sent == null) {
        continue;
      }
      Object request;
      try {
        request = Blobs.getJson(reply.sent);
      } catch (Blobs.BlobError | IllegalArgumentException | Text.NotJson gone) {
        continue;
      }
      List<ToolCall> tools = new ArrayList<>();
      for (ToolCall tool : reply.tools) {
        tools.add(new ToolCall(tool.name, Blobs.whole(tool.arguments, tool.full), tool.id, null));
      }
      Turn turn = new Turn();
      turn.number = found.size() + 1;
      turn.request = Text.map(request);
      turn.said = new Said(reply.text, tools);
      turn.call = reply.call;
      found.add(turn);
    }
    return found;
  }

  /** Write a tool's arguments so that two calls that mean the same are the same text. */
  private static String sorted(String arguments) {
    Object given;
    try {
      given = Text.parse(arguments);
    } catch (Text.NotJson plainText) {
      return arguments;
    }
    return Text.dumps(given, true);
  }

  /** Folds a post's history into one {@code PostRecord}. */
  private static final class Reader {
    private final DataConverter converter;
    private final PostRecord post;
    private final Map<Long, Activity> scheduled = new HashMap<>();
    private final Map<Long, Wait> waits = new HashMap<>();

    Reader(DataConverter converter, PostRecord post) {
      this.converter = converter;
      this.post = post;
    }

    /** Take the next event. */
    void take(HistoryEvent event) {
      double at = seconds(event.getEventTime());
      String kind = event.getAttributesCase().name().toLowerCase(Locale.ROOT);
      if (event.hasWorkflowExecutionStartedEventAttributes()) {
        WorkflowExecutionStartedEventAttributes started = event.getWorkflowExecutionStartedEventAttributes();
        Post begun = read(started.getInput().getPayloads(0), Post.class);
        post.text = begun.text;
        post.model = begun.model;
        post.began = at;
      } else if (event.hasActivityTaskScheduledEventAttributes()) {
        ActivityTaskScheduledEventAttributes asked = event.getActivityTaskScheduledEventAttributes();
        Activity activity = new Activity();
        activity.label = summary(event);
        activity.name = asked.getActivityType().getName();
        activity.scheduled = at;
        Class<?> input = activity.name.equals(MODEL) ? ModelRequest.class : ToolRequest.class;
        activity.asked = read(asked.getInput().getPayloads(0), input);
        scheduled.put(event.getEventId(), activity);
        post.activities.add(activity);
      } else if (event.hasTimerStartedEventAttributes()) {
        if (summary(event).startsWith(PERSON)) {
          Wait wait = new Wait();
          wait.began = at;
          waits.put(event.getEventId(), wait);
          post.waits.add(wait);
        }
      } else if (event.hasTimerFiredEventAttributes()) {
        decided(event.getTimerFiredEventAttributes().getStartedEventId(), at);
      } else if (event.hasTimerCanceledEventAttributes()) {
        decided(event.getTimerCanceledEventAttributes().getStartedEventId(), at);
      } else if (CLOSED.contains(kind)) {
        end(kind, at);
      } else {
        follow(event, at);
      }
    }

    /** End the post, with whatever was open in it. */
    private void end(String closed, double at) {
      post.ended = at;
      String prefix = "workflow_execution_";
      post.status = closed.substring(prefix.length(), closed.length() - "_event_attributes".length());
      for (Activity activity : post.activities) {
        activity.ended = open(activity.ended) ? Double.valueOf(at) : activity.ended;
      }
      for (Wait wait : post.waits) {
        wait.ended = open(wait.ended) ? Double.valueOf(at) : wait.ended;
      }
    }

    /** Follow an activity to its end. */
    private void follow(HistoryEvent event, double at) {
      if (event.hasActivityTaskStartedEventAttributes()) {
        ActivityTaskStartedEventAttributes started = event.getActivityTaskStartedEventAttributes();
        Activity activity = scheduled.get(started.getScheduledEventId());
        if (activity != null) {
          activity.started = at;
          activity.attempts = started.getAttempt();
        }
      } else if (event.hasActivityTaskCompletedEventAttributes()) {
        ActivityTaskCompletedEventAttributes completed = event.getActivityTaskCompletedEventAttributes();
        Activity activity = scheduled.get(completed.getScheduledEventId());
        if (activity != null) {
          activity.ended = at;
          if (activity.name.equals(MODEL)) {
            activity.reply = read(completed.getResult().getPayloads(0), ModelReply.class);
          } else {
            activity.used = read(completed.getResult().getPayloads(0), ToolUse.class);
          }
        }
      } else if (event.hasActivityTaskFailedEventAttributes()) {
        ActivityTaskFailedEventAttributes failed = event.getActivityTaskFailedEventAttributes();
        Activity activity = scheduled.get(failed.getScheduledEventId());
        if (activity != null) {
          activity.ended = at;
          activity.failure = failed.getFailure().getMessage();
        }
      } else if (event.hasActivityTaskTimedOutEventAttributes()) {
        ActivityTaskTimedOutEventAttributes timedOut = event.getActivityTaskTimedOutEventAttributes();
        Activity activity = scheduled.get(timedOut.getScheduledEventId());
        if (activity != null) {
          activity.ended = at;
          String message = timedOut.getFailure().getMessage();
          activity.failure = message.isEmpty() ? "it timed out" : message;
        }
      } else if (event.hasActivityTaskCanceledEventAttributes()) {
        ActivityTaskCanceledEventAttributes canceled = event.getActivityTaskCanceledEventAttributes();
        Activity activity = scheduled.get(canceled.getScheduledEventId());
        if (activity != null) {
          activity.ended = at;
          activity.failure = "cancelled";
        }
      }
    }

    /** End a wait for a person. */
    private void decided(long startedEventId, double at) {
      Wait wait = waits.get(startedEventId);
      if (wait != null) {
        wait.ended = at;
      }
    }

    /** Read the label that the workflow gave a step or a timer. */
    private String summary(HistoryEvent event) {
      Payload summary = event.getUserMetadata().getSummary();
      if (summary.getData().isEmpty()) {
        return "";
      }
      String label = read(summary, String.class);
      return label == null ? "" : label;
    }

    private <T> T read(Payload payload, Class<T> kind) {
      return converter.fromPayload(payload, kind, kind);
    }

    /** Say whether an end is still open: Python takes a time of zero for no time too. */
    private static boolean open(Double ended) {
      return ended == null || ended == 0;
    }

    private static double seconds(Timestamp time) {
      return (time.getSeconds() * 1_000_000L + time.getNanos() / 1000) / 1e6;
    }
  }
}
