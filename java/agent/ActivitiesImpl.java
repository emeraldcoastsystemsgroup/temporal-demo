/*
 * The two activities: one agentic turn (from inside), and one whole post (from outside). A third stops a post.
 * `agent/activities.py` in Java.
 *
 * Both ask the harness for a piece of work, wait while it is done, and return what the model was sent and what it
 * wrote. The harness is a separate process, so a worker that dies here loses nothing: the next attempt asks for the
 * same piece of work by name, and joins it or gets its result.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.Ask;
import agent.Shared.ModelCall;
import agent.Shared.Outcome;
import agent.Shared.Post;
import agent.Shared.Step;
import agent.Shared.ToolUse;
import blocks.Connect;
import blocks.Numbers;
import blocks.Work;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.google.protobuf.ByteString;
import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInfo;
import io.temporal.api.common.v1.Payload;
import io.temporal.client.ActivityCanceledException;
import io.temporal.client.ActivityCompletionException;
import io.temporal.client.ActivityNotExistsException;
import io.temporal.common.converter.DataConverter;
import io.temporal.failure.ApplicationFailure;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** What a Java worker on the agent task queue runs for each of the three steps. */
public final class ActivitiesImpl implements Activities {
  /** How much of a tool's input and output an {@code Outcome} carries. The next turn's context has all of it. */
  public static final int MAX_TOOL_TEXT = 4000;

  /**
   * The largest value Temporal stores: an activity's result above it is refused, and trying again does not shrink it.
   *
   * <p>It is the Temporal Service's default limit for one value
   * (https://docs.temporal.io/self-hosted-guide/defaults).
   */
  public static final int MOST_STORED = 2 * 1024 * 1024;

  /** Writes a value the way this worker hands it to Temporal, to measure it. */
  private static final DataConverter STORED = Connect.converter();

  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  @Override
  public Outcome agenticTurn(Step step) {
    try {
      return askHarness(step, step.post.id() + ", turn " + step.turn);
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  @Override
  public Outcome answerPost(Step step) {
    try {
      return askHarness(step, step.post.id());
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  @Override
  public Void stopAgent(Post post) {
    try {
      Client.connectTo(post.harness, () -> {}).stop(post);
      return null;
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  /**
   * Give a failure the type it has when the step runs in Python: the name of the error Python raises for it.
   *
   * @param error What went wrong in a step.
   * @return The failure to throw. A failure that has its type already, and a cancel, come back as they are.
   */
  public static RuntimeException asPython(RuntimeException error) {
    if (error instanceof Http.TransportError) {
      return ApplicationFailure.newFailure(error.getMessage(), ((Http.TransportError) error).kind);
    }
    if (error instanceof Http.StatusError) {
      return ApplicationFailure.newFailure(error.getMessage(), "HTTPStatusError");
    }
    if (error instanceof Client.HarnessError) {
      return ApplicationFailure.newFailure(error.getMessage(), "HarnessError");
    }
    if (error instanceof Text.NotJson) {
      return ApplicationFailure.newFailure(error.getMessage(), "JSONDecodeError");
    }
    return error;
  }

  /**
   * Give one piece of work to the harness and wait for the outcome.
   *
   * <p>A failure tells Temporal what to do. The harness does not answer, or the model did not: Temporal tries again.
   * The harness gave up, or the record is too large to store: trying again would not help.
   *
   * @param step The post, the turn's number and a person's answers.
   * @param name The work's name. The harness does each name once.
   * @return What the harness did.
   */
  private static Outcome askHarness(Step step, String name) {
    ActivityInfo info = Activity.getExecutionContext().getInfo();
    say(name + (info.getAttempt() > 1 ? "  (attempt " + info.getAttempt() + ")" : ""));
    // While the harness works, this step goes on telling Temporal that it is alive, and hears of a cancel there.
    Runnable alive = () -> Work.heartbeat(null);
    Client.Harness harness = Client.connectTo(step.post.harness, alive);
    Map<String, Object> report;
    try {
      alive.run();
      harness.open(step.post);
      report = harness.run(step.post, name, step.answers);
    } catch (ActivityCompletionException cancelled) {
      stopIfCancelled(step.post, cancelled);
      throw cancelled;
    } catch (Http.TransportError error) { // it is starting, or it died: the retry finds it again
      throw ApplicationFailure.newFailure("the harness does not answer (" + error.getMessage() + ")", "HarnessDown");
    }
    String status = String.valueOf(report.get("status"));
    if (status.equals("failed")) { // the model did not answer; Temporal decides when to try again
      throw ApplicationFailure.newFailure(String.valueOf(report.get("error")), "ModelUnavailable");
    }
    if (status.equals("ended")) { // the harness gave up: trying the same thing again would not help
      throw ApplicationFailure.newNonRetryableFailure("the harness stopped: " + report.get("error"), "HarnessEnded");
    }
    List<Map<String, Object>> written = harness.written(step.post.session(), step.post.messageId());
    boolean inside = step.post.view.equals(Shared.INSIDE);
    int from = inside ? Math.max(0, written.size() - 1) : 0;
    Outcome outcome = fits(outcome(report, written.subList(from, written.size())));
    String calls = outcome.modelCalls + " model call" + (outcome.modelCalls == 1 ? "" : "s");
    say(name + ": " + outcome.status + ", " + calls);
    return outcome;
  }

  /**
   * Make sure that Temporal can store a turn's record. The context it holds only grows, so one can get too big.
   *
   * @param outcome What the turn gave.
   * @return The same outcome.
   * @throws ApplicationFailure It is larger than Temporal stores. Trying again would not make it smaller.
   */
  public static Outcome fits(Outcome outcome) {
    int size = asPythonStores(outcome);
    if (size >= MOST_STORED) {
      throw ApplicationFailure.newNonRetryableFailure(
          "this turn's record is " + Numbers.fixed(size / 1_048_576.0, 1, false)
              + " MB, and Temporal stores at most 2 MB "
              + "in one value. Start a new conversation, or choose a model with a smaller context.",
          "TooLargeToStore");
    }
    return outcome;
  }

  /**
   * Measure a record as Python's worker writes it, so that both languages refuse the same records.
   *
   * <p>Python writes every character outside ASCII as {@code \\uXXXX}, six bytes where this worker stores two or three.
   * A record in another script that Python would refuse is refused here too, though this worker's own copy is smaller.
   * Numbers are written a little differently in the two languages, so the two sizes can differ by a few bytes.
   *
   * @param outcome What the turn gave.
   * @return The size of the value in bytes, with what Temporal adds to it.
   */
  private static int asPythonStores(Outcome outcome) {
    Payload stored = STORED.toPayload(outcome).get();
    try {
      byte[] escaped = Shared.JSON.writer().with(JsonWriteFeature.ESCAPE_NON_ASCII).writeValueAsBytes(outcome);
      return stored.toBuilder().setData(ByteString.copyFrom(escaped)).build().getSerializedSize();
    } catch (JsonProcessingException unwritable) {
      return stored.getSerializedSize();
    }
  }

  /** Stop the agent when the workflow was cancelled or ended, but not when only this worker is shutting down. */
  private static void stopIfCancelled(Post post, ActivityCompletionException cancelled) {
    if (cancelled instanceof ActivityCanceledException || cancelled instanceof ActivityNotExistsException) {
      Client.connectTo(post.harness, () -> {}).stop(post);
    }
  }

  /**
   * Combine the hooks' report and the model's own messages into the one record Temporal stores.
   *
   * @param report What the harness said about the piece of work.
   * @param messages The model's messages that belong to it, oldest first.
   * @return The record.
   */
  public static Outcome outcome(Map<String, Object> report, List<Map<String, Object>> messages) {
    Outcome made = new Outcome();
    made.status = String.valueOf(report.get("status"));
    made.context = String.valueOf(report.get("context"));
    List<Object> sent = Text.list(report.get("sent"));
    List<String> said = new ArrayList<>();
    for (int place = 0; place < messages.size(); place++) {
      Map<String, Object> message = messages.get(place);
      for (Object each : Text.list(message.get("content"))) {
        Map<String, Object> part = Text.map(each);
        if ("tool".equals(part.get("type"))) {
          made.tools.add(toolUse(part));
        } else if ("text".equals(part.get("type")) && place == messages.size() - 1) {
          said.add(String.valueOf(part.get("text")));
        }
      }
      ModelCall call = modelCall(message, sent);
      made.calls.add(call);
      made.tokensIn += call.tokensIn;
      made.tokensOut += call.tokensOut;
    }
    made.response = Text.strip(String.join("\n", said));
    for (Object each : Text.list(report.get("asks"))) {
      Map<String, Object> ask = Text.map(each);
      List<String> resources = new ArrayList<>();
      for (Object resource : Text.list(ask.get("resources"))) {
        resources.add(String.valueOf(resource));
      }
      String what = String.join(" ", resources);
      made.asks.add(new Ask(String.valueOf(ask.get("id")), what.isEmpty() ? String.valueOf(ask.get("action")) : what));
    }
    made.modelCalls = messages.size();
    return made;
  }

  /**
   * Read how long one call of the model took from the harness's record of it.
   *
   * @param message The model's message.
   * @param sent When each request left the harness, in milliseconds since 1970. One that failed was sent again.
   * @return The call. While it goes on, its times are the ones so far.
   */
  public static ModelCall modelCall(Map<String, Object> message, List<Object> sent) {
    Map<String, Object> times = Text.map(message.get("time"));
    Map<String, Object> tokens = Text.map(message.get("tokens"));
    double created = number(times.get("created"));
    Object firstWord = Text.truthy(times.get("firstToken")) ? times.get("firstToken") : times.get("completed");
    double first = Text.truthy(firstWord) ? number(firstWord) : created;
    double began = created;
    boolean found = false;
    for (Object each : sent) {
      double moment = number(each);
      if (created <= moment && moment <= first && (!found || moment > began)) {
        began = moment;
        found = true;
      }
    }
    double streamed = Text.truthy(times.get("streamed")) ? number(times.get("streamed")) : first;
    ModelCall call = new ModelCall();
    Object model = Text.map(message.get("model")).get("id");
    call.model = model == null ? "" : String.valueOf(model);
    call.began = began / 1000;
    call.first = (first - began) / 1000;
    call.seconds = (Math.max(first, streamed) - began) / 1000;
    call.tokensIn = whole(tokens.get("input")) + whole(Text.map(tokens.get("cache")).get("read"));
    call.tokensOut = whole(tokens.get("output")) + whole(tokens.get("reasoning"));
    return call;
  }

  /**
   * Read one tool the model used from the harness's record of it.
   *
   * @param part The tool's entry in the model's message.
   * @return The tool, its input, its output and the time it took.
   */
  public static ToolUse toolUse(Map<String, Object> part) {
    Map<String, Object> state = Text.map(part.get("state"));
    Map<String, Object> times = Text.map(part.get("time"));
    Object input = Text.truthy(state.get("input")) ? state.get("input") : new java.util.LinkedHashMap<String, Object>();
    String[] plain = Actions.plain(String.valueOf(part.get("name")), input);
    List<String> texts = new ArrayList<>();
    for (Object item : Text.list(state.get("content"))) {
      if (item instanceof Map) {
        Object text = Text.map(item).get("text");
        texts.add(text == null ? "" : String.valueOf(text));
      }
    }
    String output = String.join("\n", texts);
    if (Text.truthy(state.get("error"))) {
      Object message = Text.map(state.get("error")).get("message");
      output = Text.strip(output + "\n" + (message == null ? "" : Text.str(message)));
    }
    ToolUse tool = new ToolUse();
    tool.name = plain[0];
    tool.input = Text.first(plain[1], MAX_TOOL_TEXT);
    tool.output = Text.first(output, MAX_TOOL_TEXT);
    tool.ok = !"error".equals(state.get("status"));
    tool.began = (times.containsKey("ran") ? number(times.get("ran")) : 0) / 1000;
    boolean timed = times.containsKey("completed") && times.containsKey("ran");
    tool.seconds = timed ? (number(times.get("completed")) - number(times.get("ran"))) / 1000 : 0.0;
    return tool;
  }

  private static double number(Object value) {
    return value instanceof Number ? ((Number) value).doubleValue() : 0;
  }

  private static int whole(Object value) {
    return value instanceof Number ? ((Number) value).intValue() : 0;
  }

  /** Print one line on the worker's console. */
  private static void say(String text) {
    System.out.println(text);
    System.out.flush();
  }
}
