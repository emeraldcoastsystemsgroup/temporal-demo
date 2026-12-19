/*
 * The agent's ordinary steps: one call of the model, and one ordinary tool. `agent/activities.py` in Java.
 *
 * Both are stateless. What they need comes in their input or from `Blobs`, and what they did goes back in their
 * result, so a worker that dies in the middle loses nothing: the next attempt, on any worker, does the same again.
 *
 * `call_model` and `run_tool` run on the agent's task queue. `shop_order` and `shop_decide` (`PrivilegedImpl`) run
 * only on the privileged one, whose worker registers nothing else, and `run_tool` refuses them.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Models.Model;
import agent.Shared.ModelCall;
import agent.Shared.ModelReply;
import agent.Shared.ModelRequest;
import agent.Shared.ToolCall;
import agent.Shared.ToolRequest;
import agent.Shared.ToolUse;
import blocks.Numbers;
import blocks.Work;
import io.grpc.StatusRuntimeException;
import io.temporal.activity.Activity;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** What a Java worker on the agent's task queue runs for its two steps. */
public final class ActivitiesImpl implements Activities {
  /** Answers of a model's server that say it cannot take this request at all, now or later. */
  public static final List<Integer> REFUSED =
      Collections.unmodifiableList(Arrays.asList(400, 401, 402, 403, 404, 413, 422));

  /** How long one shell command may run, in seconds. */
  public static final int SHELL_SECONDS = 120;

  /** How long reading, writing or listing files may take, in seconds. */
  public static final int FILE_SECONDS = 20;

  /** The program in the sandbox that reads, writes and lists files: {@code python/agent/box/files.py}. */
  public static final List<String> FILES =
      Collections.unmodifiableList(Arrays.asList("/usr/bin/python3", "-I", "/opt/files.py"));

  /** A {@code retry-after} header that Python reads as seconds: digits, with at most one point among them. */
  private static final Pattern SECONDS = Pattern.compile("(?=.*\\d)\\d*\\.?\\d*");

  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  @Override
  public ModelReply callModel(ModelRequest request) {
    try {
      return called(request);
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  @Override
  public ToolUse runTool(ToolRequest request) {
    try {
      ToolCall call = whole(request.call);
      if (Toolbox.privileged(call)) {
        throw ApplicationFailure.newNonRetryableFailure(
            "shop " + String.join(" ", Toolbox.shopWords(call)) + " changes something: it runs only on the task "
                + "queue " + Shared.PRIVILEGED_QUEUE + ", after a person agreed",
            "PrivilegedTool");
      }
      double began = now();
      String[] plain = Actions.plain(call.name, call.arguments);
      say(request.chat + ": " + Text.first(plain[0] + " " + plain[1], 100));
      Work.heartbeat(null);
      Object[] done = ordinary(request.chat, call);
      return used(request, call, (Boolean) done[0], (String) done[1], began);
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  /** Make one call of the model: the request, the answer as it is written, and the context after it. */
  private static ModelReply called(ModelRequest request) {
    say("post-" + request.chat + "-" + request.number + ", model call " + request.turn);
    Model model;
    try {
      model = Models.find(request.model);
    } catch (Models.Problem none) {
      throw ApplicationFailure.newNonRetryableFailure(none.getMessage(), "NoSuchModel");
    }
    List<Object> messages =
        request.context != null ? new ArrayList<>(Text.list(Blobs.getJson(request.context))) : new ArrayList<>();
    if (!request.asked.isEmpty()) {
      messages.add(message("user", request.asked));
    }
    for (ToolUse result : request.results) {
      Map<String, Object> answer = new LinkedHashMap<>();
      answer.put("role", "tool");
      answer.put("tool_call_id", result.id);
      answer.put("content", Blobs.whole(result.output, result.full));
      messages.add(answer);
    }
    List<Object> all = new ArrayList<>();
    all.add(message("system", rules()));
    all.addAll(messages);
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("model", model.id);
    body.put("messages", all);
    body.put("tools", Toolbox.TOOLS);
    body.put("stream", true);
    body.put("stream_options", Collections.singletonMap("include_usage", true));
    Shared.BlobRef sent = Blobs.putJson(body, request.chat);
    if (Files.exists(Shared.MODEL_DOWN)) {
      throw ApplicationFailure.newFailure(
          "the model answered 503 Service Unavailable: it is switched off", "ModelUnavailable");
    }
    double began = now();
    long clock = System.nanoTime();
    Models.Streamed streamed;
    try {
      streamed = Models.stream(model, model.prepared(body), clock, () -> Work.heartbeat(null));
    } catch (Http.StatusError error) {
      throw refusal(error.response);
    } catch (Http.TransportError error) {
      throw ApplicationFailure.newFailure(
          "the model does not answer: " + error.kind + "(" + Text.repr(String.valueOf(error.getMessage())) + ")",
          "ModelUnavailable");
    }
    Stream.Answer answer = streamed.answer;
    if (!answer.error.isEmpty() || !answer.finished) {
      String reason = !answer.error.isEmpty() ? answer.error : "its answer was cut off";
      throw ApplicationFailure.newFailure("the model did not finish: " + reason, "ModelUnavailable");
    }
    List<ToolCall> calls = new ArrayList<>();
    List<Object> asked = new ArrayList<>();
    for (int place = 0; place < answer.tools.size(); place++) {
      Stream.AskedTool tool = answer.tools.get(place);
      String id = !tool.id.isEmpty() ? tool.id : "call_" + request.turn + "_" + place;
      Blobs.Kept arguments = Blobs.keep(tool.arguments, request.chat);
      calls.add(new ToolCall(tool.name, arguments.preview, id, arguments.full));
      Map<String, Object> function = new LinkedHashMap<>();
      function.put("name", tool.name);
      function.put("arguments", tool.arguments);
      Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("id", id);
      entry.put("type", "function");
      entry.put("function", function);
      asked.add(entry);
    }
    Map<String, Object> said = message("assistant", answer.text);
    if (!calls.isEmpty()) {
      said.put("tool_calls", asked);
    }
    double seconds = (System.nanoTime() - clock) / 1e9;
    say("post-" + request.chat + "-" + request.number + ", model call " + request.turn + ": " + calls.size()
        + " tool calls, " + Numbers.fixed(seconds, 1, false) + " s");
    List<Object> after = new ArrayList<>(messages);
    after.add(said);
    ModelReply reply = new ModelReply();
    reply.text = Text.strip(answer.text);
    reply.tools = calls;
    reply.thinking = Text.first(answer.thinking, Shared.PREVIEW);
    reply.sent = sent;
    reply.context = Blobs.putJson(after, request.chat);
    ModelCall call = new ModelCall();
    call.model = model.id;
    call.began = began;
    call.first = streamed.first != 0 ? streamed.first : seconds;
    call.seconds = seconds;
    call.tokensIn = answer.tokensIn;
    call.tokensOut = answer.tokensOut;
    reply.call = call;
    return reply;
  }

  /**
   * Read what the model is told about its work. It is read for each call, so a change counts at once.
   *
   * @return The rules: {@code python/agent/box/AGENTS.md}, the same for both languages.
   */
  public static String rules() {
    try {
      return new String(Files.readAllBytes(Sandbox.RULES), StandardCharsets.UTF_8);
    } catch (IOException unreadable) {
      throw new UncheckedIOException(unreadable);
    }
  }

  /**
   * Carry out a call that changes nothing outside the workspace.
   *
   * @param chat The conversation, whose workspace it works in.
   * @param call The call, with all of its arguments.
   * @return Whether it worked, and what it printed.
   */
  private static Object[] ordinary(String chat, ToolCall call) {
    Map<String, Object> given = Toolbox.arguments(call);
    Path workspace = Shared.workspace(chat);
    if (call.name.equals(Toolbox.SHOP)) {
      try {
        return done(true, new Shop(client()).run(Toolbox.shopWords(call), Toolbox.READ_ONLY));
      } catch (Shop.ShopError error) {
        return done(false, error.getMessage());
      }
    }
    if (call.name.equals(Toolbox.SHELL)) {
      String command = Toolbox.text(given, "command");
      if (command.isEmpty()) {
        return done(false, "The shell needs a command.");
      }
      Sandbox.Ran ran = sandboxed(workspace, Arrays.asList("/bin/bash", "-c", command), SHELL_SECONDS, new byte[0]);
      String printed = ran.code == 0 ? ran.printed : leftStrip(ran.printed + "\n(exit code " + ran.code + ")");
      return done(ran.code == 0, printed);
    }
    String path = Toolbox.text(given, "path");
    path = path.startsWith(Sandbox.WORK) ? path.substring(Sandbox.WORK.length()) : path;
    while (path.startsWith("/")) {
      path = path.substring(1);
    }
    Sandbox.Ran ran;
    if (call.name.equals(Toolbox.READ) && !path.isEmpty()) {
      ran = sandboxed(workspace, files("read", path), FILE_SECONDS, new byte[0]);
    } else if (call.name.equals(Toolbox.WRITE) && !path.isEmpty()) {
      byte[] content = Toolbox.text(given, "content").getBytes(StandardCharsets.UTF_8);
      ran = sandboxed(workspace, files("write", path), FILE_SECONDS, content);
    } else if (call.name.equals(Toolbox.LIST)) {
      ran = sandboxed(workspace, files("list", path.isEmpty() ? "." : path), FILE_SECONDS, new byte[0]);
    } else if (call.name.equals(Toolbox.READ) || call.name.equals(Toolbox.WRITE)) {
      return done(false, call.name + " needs a path.");
    } else {
      List<String> offered = new ArrayList<>();
      for (Map<String, Object> tool : Toolbox.TOOLS) {
        offered.add(String.valueOf(Text.map(tool.get("function")).get("name")));
      }
      return done(false, "No tool named " + call.name + ". The tools are " + String.join(", ", offered) + ".");
    }
    return done(ran.code == 0, ran.printed);
  }

  /** Run a program in the conversation's sandbox, telling Temporal twice a second that the step is alive. */
  private static Sandbox.Ran sandboxed(Path workspace, List<String> argv, int seconds, byte[] given) {
    return Sandbox.run(workspace, argv, seconds, given, () -> Work.heartbeat(null));
  }

  /** Make the command line of the program that reads, writes and lists files. */
  private static List<String> files(String what, String path) {
    List<String> argv = new ArrayList<>(FILES);
    argv.add(what);
    argv.add(path);
    return argv;
  }

  private static Object[] done(boolean ok, String output) {
    return new Object[] {ok, output};
  }

  /**
   * Write down what a tool did, with long output kept beside the history.
   *
   * @param request The conversation and the call.
   * @param call The call, with all of its arguments.
   * @param ok Whether it worked.
   * @param output What it printed.
   * @param began When it began, in Unix seconds.
   * @return The tool's result.
   */
  static ToolUse used(ToolRequest request, ToolCall call, boolean ok, String output, double began) {
    String[] plain = Actions.plain(call.name, call.arguments);
    Blobs.Kept kept = Blobs.keep(output, request.chat);
    double seconds = now() - began;
    ToolUse used = new ToolUse(plain[0], Text.first(plain[1], Shared.PREVIEW), kept.preview, ok, call.id);
    used.began = began;
    used.seconds = seconds;
    used.full = kept.full;
    return used;
  }

  /**
   * Get a call with all of its arguments back.
   *
   * @param call The call as the history has it.
   * @return The call with all of its arguments.
   */
  static ToolCall whole(ToolCall call) {
    return call.full != null ? new ToolCall(call.name, Blobs.whole(call.arguments, call.full), call.id, null) : call;
  }

  /** Turn a model server's error into a failure: one that Temporal retries, or one that it does not. */
  private static ApplicationFailure refusal(Http.Response response) {
    String text = Text.first(Text.strip(response.text()), 300);
    int code = response.status;
    if (REFUSED.contains(code)) {
      return ApplicationFailure.newNonRetryableFailure(
          "the model refused the request: HTTP " + code + " " + text, "ModelRefused");
    }
    String wait = response.headers.getOrDefault("retry-after", "");
    Duration delay = SECONDS.matcher(wait).matches() ? Duration.ofMillis(Math.round(Double.parseDouble(wait) * 1000))
        : null;
    // A delay of zero is left out, as Python leaves it out: then the retry policy's own delay applies.
    return ApplicationFailure.newFailureWithCauseAndDelay(
        "the model is busy: HTTP " + code + " " + text, "ModelUnavailable", null,
        delay == null || delay.isZero() ? null : delay);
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
    if (error instanceof Text.NotJson) {
      return ApplicationFailure.newFailure(error.getMessage(), "JSONDecodeError");
    }
    if (error instanceof Blobs.BlobError) {
      return ApplicationFailure.newFailure(error.getMessage(), "BlobError");
    }
    if (error instanceof IllegalArgumentException) {
      return ApplicationFailure.newFailure(error.getMessage(), "ValueError");
    }
    if (error instanceof StatusRuntimeException) {
      return ApplicationFailure.newFailure(error.getMessage(), "RPCError");
    }
    return error;
  }

  /** Take the white space off the beginning of a text, as Python's {@code str.lstrip()} does. */
  private static String leftStrip(String text) {
    int from = 0;
    while (from < text.length() && Text.isSpace(text.charAt(from))) {
      from += 1;
    }
    return text.substring(from);
  }

  private static Map<String, Object> message(String role, String content) {
    Map<String, Object> message = new LinkedHashMap<>();
    message.put("role", role);
    message.put("content", content);
    return message;
  }

  /** The time now, in Unix seconds. */
  static double now() {
    return System.currentTimeMillis() / 1000.0;
  }

  /** The connection to Temporal of the step that runs. */
  static io.temporal.client.WorkflowClient client() {
    return Activity.getExecutionContext().getWorkflowClient();
  }

  /**
   * Print one line on the worker's console.
   *
   * @param text What to print.
   */
  static void say(String text) {
    System.out.println(text);
    System.out.flush();
  }
}
