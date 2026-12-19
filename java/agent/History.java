/*
 * Read back what Temporal stored while the agent answered a post: each step, each wait, and each turn's input.
 * The part of `agent/history.py` that a step and the starter use, in Java.
 *
 * Nothing here asks the harness. A finished post cannot change any more, so it is read once and kept.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.ModelCall;
import agent.Shared.Outcome;
import agent.Shared.Post;
import agent.Shared.Step;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.temporal.api.common.v1.Payload;
import io.temporal.api.history.v1.ActivityTaskCompletedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskFailedEventAttributes;
import io.temporal.api.history.v1.ActivityTaskScheduledEventAttributes;
import io.temporal.api.history.v1.ActivityTaskStartedEventAttributes;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.api.history.v1.WorkflowExecutionStartedEventAttributes;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowNotFoundException;
import io.temporal.common.converter.DataConverter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/** A post as Temporal recorded it, and the turns it was made of. */
public final class History {
  /** How {@code blocks.Human} labels the timer of a person's decision. */
  public static final String PERSON = "deadline for: ";

  /** The activity that follows when a person stops a post. It answers nothing. */
  public static final String STOP = "stop_agent";

  /** How many finished posts are kept in memory. */
  public static final int MOST_KEPT = 200;

  /** Finished posts, by workflow and number, the oldest first. */
  private static final Map<String, PostRecord> KEPT = new LinkedHashMap<>();

  private History() {}

  /** One activity of a post: one turn from inside, the whole post from outside. Times are Unix seconds. */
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

    /** What it returned, or null when it has not, or failed. */
    public Outcome outcome;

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
    /** The workflow's id: the post's own from inside, the conversation's from outside. */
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

    /** The harness that answered it. */
    public String harness = "";

    /** Make an empty one, for its fields to be filled. */
    public PostRecord() {}

    /**
     * List every call of the model, once. The step before a person's decision and the one after it report the same.
     *
     * @return The calls, in the order they were first reported.
     */
    public List<ModelCall> calls() {
      Map<Double, ModelCall> once = new LinkedHashMap<>();
      for (Activity activity : activities) {
        if (activity.outcome != null) {
          for (ModelCall call : activity.outcome.calls) {
            once.put(call.began, call);
          }
        }
      }
      return new ArrayList<>(once.values());
    }
  }

  /** A tool the model asked for, with everything it was given. */
  public static final class ToolCall {
    /** The tool's name, as the model wrote it. */
    public String name = "";

    /** What it was given: JSON, as text. */
    public String arguments = "";

    /**
     * Make a tool call.
     *
     * @param name The tool's name.
     * @param arguments What it was given.
     */
    public ToolCall(String name, String arguments) {
      this.name = name;
      this.arguments = arguments;
    }

    /**
     * Name the action this call stands for.
     *
     * @return The action.
     */
    public String action() {
      String[] plain = Actions.plain(name, arguments);
      return Actions.actionOf(plain[0], plain[1]);
    }

    /**
     * Give its input as the pages show it: the command, the file's name, or all of it.
     *
     * @return The input.
     */
    public String shown() {
      return Actions.plain(name, arguments)[1];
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
        actions.add(tool.action());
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
        inputs.add(tool.shown());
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
    /** Which turn of its post it is, counted from 1. */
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
   * @param workflowId The workflow's id: the post's own from inside, the conversation's from outside.
   * @param number The post's number. From outside, the workflow holds several.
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
   * Take a post apart into the turns it was made of, each with the exact input the model had.
   *
   * <p>Every turn's context is the one before it with something added, so the last one holds them all: cut it off
   * before each of the model's own messages. That is why a whole post needs only one stored context.
   *
   * @param post The post.
   * @return The turns, oldest first. Without a stored context there are none.
   */
  public static List<Turn> turns(PostRecord post) {
    Outcome newest = null;
    for (Activity activity : post.activities) {
      if (activity.outcome != null && !activity.outcome.context.isEmpty()) {
        newest = activity.outcome;
      }
    }
    List<Turn> turns = new ArrayList<>();
    if (newest == null) {
      return turns;
    }
    Map<String, Object> last = Text.map(Text.parse(newest.context));
    List<Object> messages = Text.list(last.get("messages"));
    int asked = -1;
    for (int place = 0; place < messages.size(); place++) {
      if ("user".equals(Text.map(messages.get(place)).get("role"))) {
        asked = place;
      }
    }
    List<Integer> answered = new ArrayList<>();
    List<Said> said = new ArrayList<>();
    for (int place = asked + 1; place < messages.size(); place++) {
      if ("assistant".equals(Text.map(messages.get(place)).get("role"))) {
        answered.add(place);
        said.add(said(Text.map(messages.get(place))));
      }
    }
    if (newest.status.equals("done")) {
      answered.add(messages.size());
      said.add(new Said(newest.response, new ArrayList<>()));
    }
    List<ModelCall> calls = post.calls();
    for (int place = 0; place < said.size(); place++) {
      Map<String, Object> request = new LinkedHashMap<>(last);
      request.put("messages", new ArrayList<>(messages.subList(0, answered.get(place))));
      Turn turn = new Turn();
      turn.number = place + 1;
      turn.request = request;
      turn.said = said.get(place);
      turn.call = calls.size() == said.size() ? calls.get(place) : null;
      turns.add(turn);
    }
    return turns;
  }

  /** Read the model's own message, as the next request repeats it. */
  private static Said said(Map<String, Object> message) {
    Object content = Text.truthy(message.get("content")) ? message.get("content") : "";
    if (content instanceof List) {
      List<String> texts = new ArrayList<>();
      for (Object part : (List<?>) content) {
        Object text = Text.map(part).get("text");
        texts.add(text == null ? "" : String.valueOf(text));
      }
      content = String.join("\n", texts);
    }
    List<ToolCall> tools = new ArrayList<>();
    for (Object call : Text.list(message.get("tool_calls"))) {
      Map<String, Object> function = Text.map(Text.map(call).get("function"));
      tools.add(new ToolCall(String.valueOf(function.get("name")), String.valueOf(function.get("arguments"))));
    }
    return new Said(Text.strip(String.valueOf(content)), tools);
  }

  /** Write a tool's arguments so that two calls that mean the same are the same text. The description is left out. */
  private static String sorted(String arguments) {
    Object given;
    try {
      given = Text.parse(arguments);
    } catch (Text.NotJson plainText) {
      return arguments;
    }
    if (given instanceof Map) {
      Text.map(given).remove("description");
    }
    return Text.dumps(given, true);
  }

  /** Folds a history's events into one post, leaving out the events of the conversation's other posts. */
  private static final class Reader {
    private final DataConverter converter;
    private final PostRecord post;

    /** The post that the events are about now. */
    private int current;

    private final Map<Long, Activity> scheduled = new HashMap<>();
    private final Map<Long, Wait> waits = new HashMap<>();

    Reader(DataConverter converter, PostRecord post) {
      this.converter = converter;
      this.post = post;
    }

    /** Take the next event. */
    void take(HistoryEvent event) {
      double at = seconds(event.getEventTime());
      if (event.hasWorkflowExecutionStartedEventAttributes()) {
        WorkflowExecutionStartedEventAttributes first = event.getWorkflowExecutionStartedEventAttributes();
        if (first.getWorkflowType().getName().equals("PostWorkflow")) {
          begin(read(first.getInput().getPayloads(0), Post.class), at);
        }
      } else if (event.hasActivityTaskScheduledEventAttributes()) {
        schedule(event, at);
      } else if (event.hasTimerStartedEventAttributes()) {
        if (current == post.number && summary(event).startsWith(PERSON)) {
          Wait wait = new Wait();
          wait.began = at;
          waits.put(event.getEventId(), wait);
          post.waits.add(wait);
        }
      } else if (event.hasTimerFiredEventAttributes()) {
        decided(event.getTimerFiredEventAttributes().getStartedEventId(), at);
      } else if (event.hasTimerCanceledEventAttributes()) {
        decided(event.getTimerCanceledEventAttributes().getStartedEventId(), at);
      } else {
        follow(event, at);
      }
    }

    /** Note which post the events are about from here on. */
    private void begin(Post begun, double at) {
      current = begun.number;
      if (begun.number == post.number) {
        post.text = begun.text;
        post.harness = begun.harness;
        post.began = post.began != 0 ? post.began : at;
      }
    }

    /** Add an activity. From outside, the first one of a post is also the post's beginning. */
    private void schedule(HistoryEvent event, double at) {
      ActivityTaskScheduledEventAttributes asked = event.getActivityTaskScheduledEventAttributes();
      if (asked.getActivityType().getName().equals(STOP)) {
        stop(read(asked.getInput().getPayloads(0), Post.class), at);
        return;
      }
      Step step = read(asked.getInput().getPayloads(0), Step.class);
      begin(step.post, at);
      if (step.post.number == post.number) {
        Activity activity = new Activity();
        activity.label = summary(event);
        activity.name = asked.getActivityType().getName();
        activity.scheduled = at;
        scheduled.put(event.getEventId(), activity);
        post.activities.add(activity);
      }
    }

    /** End a post that a person stopped, with whatever was open in it. */
    private void stop(Post stopped, double at) {
      if (stopped.number == post.number) {
        post.ended = at;
        for (Activity activity : post.activities) {
          activity.ended = open(activity.ended) ? Double.valueOf(at) : activity.ended;
        }
        for (Wait wait : post.waits) {
          wait.ended = open(wait.ended) ? Double.valueOf(at) : wait.ended;
        }
      }
    }

    /** Follow an activity to its end, and the post to its. */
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
          activity.outcome = read(completed.getResult().getPayloads(0), Outcome.class);
          if (activity.outcome != null && activity.outcome.status.equals("done")) {
            post.ended = at;
          }
        }
      } else if (event.hasActivityTaskFailedEventAttributes()) {
        ActivityTaskFailedEventAttributes failed = event.getActivityTaskFailedEventAttributes();
        Activity activity = scheduled.get(failed.getScheduledEventId());
        if (activity != null) {
          activity.ended = at;
          post.ended = at;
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
