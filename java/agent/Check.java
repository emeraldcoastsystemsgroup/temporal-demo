/*
 * What the tests run to compare the agent's plain logic in Java with Python's: `tests/test_agent_languages.py`.
 *
 *     ./bin/java agent.Check actions < cases.jsonl      a tool call in plain words, and the action it stands for
 *     ./bin/java agent.Check tools < cases.jsonl        a tool call's arguments, and whether a person must agree
 *     ./bin/java agent.Check blobs < cases.jsonl        values kept beside the history, and read back
 *     ./bin/java agent.Check turns < cases.jsonl        a post's model calls, each with the request it sent
 *     ./bin/java agent.Check compared < cases.jsonl     two choices, compared by plain code
 *     ./bin/java agent.Check sums < cases.jsonl         the tries of a comparison added up, and the decision
 *     ./bin/java agent.Check stream < cases.jsonl       a model's answer, read as it is written
 *     ./bin/java agent.Check titles < cases.jsonl       the memo of a workflow that answers people
 *     ./bin/java agent.Check models < cases.jsonl       the list of models, the default, and a request made ready
 *     ./bin/java agent.Check words < cases.jsonl        the fixed texts and settings
 *     ./bin/java agent.Check replay < cases.jsonl       a history that Python's workflow wrote, replayed in Java
 *
 * Each line that goes in is one case as JSON, and one line of JSON comes out for it.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Analysis.Summary;
import agent.Analysis.Try;
import agent.History.Activity;
import agent.History.PostRecord;
import agent.History.Said;
import agent.History.Turn;
import agent.Models.Model;
import agent.Rerun.TurnRef;
import agent.Shared.BlobRef;
import agent.Shared.ModelReply;
import agent.Shared.ToolCall;
import blocks.Connect;
import com.fasterxml.jackson.core.type.TypeReference;
import com.google.protobuf.util.JsonFormat;
import io.temporal.client.WorkflowClient;
import io.temporal.client.schedules.Schedule;
import io.temporal.client.schedules.ScheduleActionStartWorkflow;
import io.temporal.client.schedules.ScheduleCalendarSpec;
import io.temporal.common.WorkflowExecutionHistory;
import io.temporal.worker.WorkerFactory;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The program the tests run. */
public final class Check {
  private Check() {}

  /**
   * Do one of the checks on every line that comes in.
   *
   * @param line The check's name.
   * @throws IOException The cases cannot be read.
   */
  public static void main(String[] line) throws IOException {
    String check = line.length == 0 ? "" : line[0];
    PrintStream out = new PrintStream(System.out, false, "UTF-8");
    BufferedReader given = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    for (String text = given.readLine(); text != null; text = given.readLine()) {
      Map<String, Object> input = Text.map(Text.parse(text));
      Object result;
      if (check.equals("actions")) {
        result = action(input);
      } else if (check.equals("tools")) {
        result = tools(input);
      } else if (check.equals("blobs")) {
        result = blobs(input);
      } else if (check.equals("turns")) {
        result = turns(input);
      } else if (check.equals("compared")) {
        result = RerunImpl.compared(new Try("model"), said(input.get("then")), said(input.get("now")));
      } else if (check.equals("sums")) {
        result = sums(input);
      } else if (check.equals("stream")) {
        result = stream(input);
      } else if (check.equals("titles")) {
        result = Start.titleMemo(String.valueOf(input.get("text")));
      } else if (check.equals("models")) {
        result = models(input);
      } else if (check.equals("words")) {
        result = words();
      } else if (check.equals("replay")) {
        result = replay(input);
      } else {
        System.err.println("usage: agent.Check actions | tools | blobs | turns | compared | sums | stream | titles | "
            + "models | words | replay");
        System.exit(2);
        return;
      }
      out.println(Shared.JSON.writeValueAsString(result));
    }
    out.flush();
    System.exit(0);
  }

  /** Say what a tool call does and which action it stands for. */
  private static Map<String, Object> action(Map<String, Object> input) {
    String[] plain = Actions.plain(String.valueOf(input.get("name")), input.get("arguments"));
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("plain", Arrays.asList(plain));
    result.put("action", Actions.actionOf(plain[0], plain[1]));
    return result;
  }

  /** Read a tool call's arguments, say whether a person must agree to it, and name the queues. */
  private static Map<String, Object> tools(Map<String, Object> input) {
    ToolCall call = Shared.JSON.convertValue(input.get("call"), ToolCall.class);
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("arguments", Toolbox.arguments(call));
    result.put("words", Toolbox.shopWords(call));
    result.put("privileged", Toolbox.privileged(call));
    result.put("question", Toolbox.question(call));
    String[] plain = Actions.plain(call.name, call.arguments);
    result.put("label", Text.first(plain[0] + ": " + plain[1], PostWorkflowImpl.LABEL_LENGTH));
    result.put("offered", Toolbox.TOOLS);
    List<String> queues = new ArrayList<>();
    for (Object queue : Text.list(input.get("queues"))) {
      queues.add(Shared.privilegedQueue(String.valueOf(queue)));
    }
    result.put("queues", queues);
    return result;
  }

  /** Keep a value and a text, and read back what the other language kept. */
  private static Map<String, Object> blobs(Map<String, Object> input) {
    String scope = String.valueOf(input.get("scope"));
    Map<String, Object> result = new LinkedHashMap<>();
    BlobRef json = Blobs.putJson(input.get("value"), scope);
    result.put("json", json);
    result.put("read", Blobs.getJson(json));
    Blobs.Kept kept = Blobs.keep(String.valueOf(input.get("text")), scope);
    result.put("kept", Arrays.asList(kept.preview, kept.full));
    result.put("whole", Blobs.whole(kept.preview, kept.full));
    if (input.get("theirs") != null) {
      BlobRef theirs = Shared.JSON.convertValue(input.get("theirs"), BlobRef.class);
      try {
        result.put("theirs", new String(Blobs.get(theirs), StandardCharsets.UTF_8));
      } catch (Blobs.BlobError refused) {
        result.put("theirs", "BlobError: " + refused.getMessage());
      } catch (IllegalArgumentException refused) {
        result.put("theirs", "ValueError: " + refused.getMessage());
      }
    }
    return result;
  }

  /** List the model calls of a post whose model calls answered as given. */
  private static List<Map<String, Object>> turns(Map<String, Object> input) {
    PostRecord post = new PostRecord();
    post.workflowId = "post-1-1";
    post.number = 1;
    post.text = String.valueOf(input.get("text"));
    for (Object each : Text.list(input.get("replies"))) {
      Activity step = new Activity();
      step.name = History.MODEL;
      step.reply = Shared.JSON.convertValue(each, ModelReply.class);
      post.activities.add(step);
    }
    List<Map<String, Object>> result = new ArrayList<>();
    for (Turn turn : History.turns(post)) {
      Map<String, Object> one = new LinkedHashMap<>();
      one.put("number", turn.number);
      one.put("request", turn.request);
      one.put("text", turn.said.text);
      one.put("tools", turn.said.tools);
      one.put("action", turn.said.action());
      one.put("shown", turn.said.shown());
      one.put("full", turn.said.full());
      one.put("call", turn.call);
      one.put("facts", RerunImpl.facts(turn, new TurnRef(post.workflowId, 1, turn.number), post.text));
      result.add(one);
    }
    return result;
  }

  /** Read a choice: its words, and the tools it asks for. */
  private static Said said(Object given) {
    Map<String, Object> choice = Text.map(given);
    List<ToolCall> tools = new ArrayList<>();
    for (Object each : Text.list(choice.get("tools"))) {
      Map<String, Object> tool = Text.map(each);
      tools.add(new ToolCall(String.valueOf(tool.get("name")), String.valueOf(tool.get("arguments"))));
    }
    return new Said(String.valueOf(choice.get("text")), tools);
  }

  /** Add up the tries of two models, and decide between them. */
  private static Map<String, Object> sums(Map<String, Object> input) {
    List<Try> tries = Shared.JSON.convertValue(input.get("tries"), new TypeReference<List<Try>>() {});
    Map<String, String> names =
        Shared.JSON.convertValue(input.get("names"), new TypeReference<Map<String, String>>() {});
    Summary current = Analysis.summarise(String.valueOf(input.get("current")), tries);
    Summary other = Analysis.summarise(String.valueOf(input.get("other")), tries);
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("current", current);
    result.put("other", other);
    result.put("shares", Arrays.asList(current.share(), other.share()));
    result.put("choice", Analysis.choose(current, other, names));
    return result;
  }

  /** Read an answer line by line, and say in which lines the model said something. */
  private static Map<String, Object> stream(Map<String, Object> input) {
    Stream.Answer answer = new Stream.Answer();
    List<Object> said = new ArrayList<>();
    for (Object each : Text.list(input.get("lines"))) {
      try {
        said.add(answer.take(String.valueOf(each)));
      } catch (Text.NotJson unreadable) {
        said.add("not JSON");
      }
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("said", said);
    result.put("answer", answer);
    return result;
  }

  /** List the models as the settings have them, and make a request ready for each. */
  private static Map<String, Object> models(Map<String, Object> input) {
    List<Object> offered = new ArrayList<>();
    for (Model model : Models.offered()) {
      Map<String, Object> one = new LinkedHashMap<>();
      one.put("id", model.id);
      one.put("label", model.label);
      one.put("url", model.url);
      one.put("served", model.served);
      one.put("reads", model.reads);
      one.put("price", model.price);
      one.put("name", model.name());
      one.put("headers", model.headers());
      one.put("provider", model.provider.id);
      one.put("prepared", model.prepared(Text.map(input.get("request"))));
      offered.add(one);
    }
    List<String> checked = new ArrayList<>();
    for (Model model : Models.checked()) {
      checked.add(model.id);
    }
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("offered", offered);
    result.put("checked", checked);
    result.put("default", Models.defaultChoice());
    result.put("request", input.get("request"));
    String found;
    try {
      found = Models.find(String.valueOf(input.get("find"))).id;
    } catch (Models.Problem none) {
      found = none.kind() + ": " + none.getMessage();
    }
    result.put("found", found);
    List<String> settings = new ArrayList<>();
    for (Object each : Text.list(input.get("fields"))) {
      List<Object> pair = Text.list(each);
      settings.add(Models.fieldSetting(String.valueOf(pair.get(0)), String.valueOf(pair.get(1))));
    }
    result.put("settings", settings);
    if (input.get("choose") != null) {
      result.put("chosen", Models.choose(String.valueOf(input.get("choose")), "It is faster.", 1.5));
      result.put("default_now", Models.defaultChoice());
    }
    return result;
  }

  /** Give the fixed texts and settings. */
  private static Map<String, Object> words() {
    Map<String, Object> result = new LinkedHashMap<>();
    result.put("judge_answers", Rerun.JUDGE_ANSWERS);
    result.put("judge_tools", Rerun.JUDGE_TOOLS);
    result.put("judge_shape", RerunImpl.judgeShape());
    result.put("posts", Rerun.POSTS);
    result.put("refused", Rerun.REFUSED);
    result.put("numbers", Arrays.asList(
        Rerun.LONGEST_ANSWER, Rerun.MOST_SHOWN, Rerun.MOST_KEPT, Rerun.MOST_SEARCHED, Compare.TRIES, Tune.MOST_TURNS,
        Tune.TIMES, Shared.MAX_TURNS, Shared.APPROVAL_SECONDS, Shared.PREVIEW, ActivitiesImpl.SHELL_SECONDS,
        ActivitiesImpl.FILE_SECONDS, PostWorkflowImpl.MODEL_SECONDS, PostWorkflowImpl.TOOL_SECONDS,
        PostWorkflowImpl.LABEL_LENGTH, ConversationWorkflowImpl.KEEP_ENTRIES, Sandbox.MOST_OUTPUT, Shop.STOCK_SECONDS,
        Analysis.ENOUGH, History.MOST_KEPT, Start.TITLE_LENGTH));
    result.put("shares", Arrays.asList(Analysis.CONFIDENCE, Analysis.FASTER, Analysis.STREAMED));
    result.put("texts", Arrays.asList(
        Shared.STOPPED, Shared.STOPPED_TEXT, Shared.DECLINED, History.PERSON, History.MODEL, Actions.ANSWER,
        Sandbox.WORK, Start.TITLE, Models.CALLED, Shop.USAGE, Shop.PROCESSES));
    result.put("lists", Arrays.asList(
        ActivitiesImpl.REFUSED, ActivitiesImpl.FILES, Toolbox.READ_ONLY, Toolbox.PRIVILEGED, Sandbox.SYSTEM,
        History.CLOSED));
    result.put("stock", Shop.STOCK);
    result.put("least", Arrays.asList(
        Analysis.atLeast(0, 0), Analysis.atLeast(3, 3), Analysis.atLeast(20, 20), Analysis.atLeast(10, 20),
        Analysis.atLeast(17, 20), Analysis.atLeast(1, 7)));
    Schedule schedule = Tune.define();
    ScheduleCalendarSpec first = schedule.getSpec().getCalendars().get(0);
    ScheduleActionStartWorkflow action = (ScheduleActionStartWorkflow) schedule.getAction();
    Map<String, Object> monthly = new LinkedHashMap<>();
    monthly.put("day", Arrays.asList(first.getDayOfMonth().get(0).getStart(), first.getDayOfMonth().get(0).getEnd()));
    monthly.put("hour", Arrays.asList(first.getHour().get(0).getStart(), first.getHour().get(0).getEnd()));
    monthly.put("month", Arrays.asList(first.getMonth().get(0).getStart(), first.getMonth().get(0).getEnd()));
    monthly.put("minute", first.getMinutes().get(0).getStart());
    monthly.put("second", first.getSeconds().get(0).getStart());
    monthly.put("zone", schedule.getSpec().getTimeZoneName());
    monthly.put("overlap", schedule.getPolicy().getOverlap().name());
    monthly.put("catchup", schedule.getPolicy().getCatchupWindow().getSeconds());
    monthly.put("workflow", action.getWorkflowType());
    monthly.put("id", action.getOptions().getWorkflowId());
    monthly.put("queue", action.getOptions().getTaskQueue());
    monthly.put("schedule", Tune.SCHEDULE_ID);
    result.put("monthly", monthly);
    return result;
  }

  /**
   * Replay a history that a workflow in Python wrote, against the same workflow in Java.
   *
   * <p>A replay runs only the workflow's code, against the recorded results: no step runs and nothing changes. The
   * Java code must ask for the same steps, timers and answers to updates in the same order as the Python did.
   *
   * @param input The history's file, as {@code tests/histories/} has it, and the workflow's name.
   * @return Empty when the Java code goes the way the history went; otherwise why it does not.
   * @throws IOException The history cannot be read.
   */
  private static String replay(Map<String, Object> input) throws IOException {
    String text = new String(Files.readAllBytes(Paths.get(String.valueOf(input.get("history")))),
        StandardCharsets.UTF_8);
    // The file is the service's own JSON of a history. The SDK's reader of it needs a library this project does not
    // have, so the protocol's own reader reads it.
    io.temporal.api.history.v1.History.Builder events = io.temporal.api.history.v1.History.newBuilder();
    JsonFormat.parser().ignoringUnknownFields().merge(text, events);
    WorkflowExecutionHistory history = new WorkflowExecutionHistory(events.build());
    // A replay runs no step and changes nothing, but the SDK asks the service what it can do before it replays.
    WorkflowClient client = Connect.connect();
    // A worker that is never started: it only lends its way of running workflow code to the replay.
    io.temporal.worker.Worker worker = WorkerFactory.newInstance(client).newWorker("replay");
    worker.registerWorkflowImplementationTypes(
        "PostWorkflow".equals(input.get("workflow")) ? PostWorkflowImpl.class : ConversationWorkflowImpl.class);
    try {
      worker.replayWorkflowExecution(history);
      return "";
    } catch (Exception failed) {
      return String.valueOf(failed.getMessage());
    } finally {
      client.getWorkflowServiceStubs().shutdownNow();
    }
  }
}
