/*
 * What a Java worker runs for each of the steps that compare models. `agent/rerun.py` in Java; `Rerun` names the
 * steps and has their values.
 *
 * Only the model is called again. No tool runs, so trying a model cannot place an order.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Analysis.Try;
import agent.History.PostRecord;
import agent.History.Said;
import agent.History.ToolCall;
import agent.History.Turn;
import agent.Models.Model;
import blocks.Work;
import io.grpc.StatusRuntimeException;
import io.temporal.activity.Activity;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowExecutionMetadata;
import io.temporal.failure.ApplicationFailure;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The steps that give a recorded input to a model again. */
public final class RerunImpl implements Rerun {
  /** How long a server may take to accept a connection for a try, in seconds. */
  public static final int CONNECT_SECONDS = 5;

  /** Make the steps, for a worker to register. */
  public RerunImpl() {}

  /** A try that took longer than a model may. */
  private static final class TooSlow extends RuntimeException {
    private static final long serialVersionUID = 1L;
  }

  @Override
  public List<TurnFacts> recordedTurns(String workflowId, int number) {
    try {
      return recorded(workflowId, number);
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  @Override
  public List<TurnFacts> latestTurns(String modelId, int most) {
    List<TurnFacts> found = new ArrayList<>();
    try (java.util.stream.Stream<WorkflowExecutionMetadata> posts =
        client().listExecutions(POSTS).limit(MOST_SEARCHED)) {
      for (Iterator<WorkflowExecutionMetadata> each = posts.iterator(); found.size() < most && each.hasNext(); ) {
        String workflowId = each.next().getExecution().getWorkflowId();
        int number = Integer.parseInt(workflowId.substring(workflowId.lastIndexOf('-') + 1));
        for (TurnFacts turn : recorded(workflowId, number)) {
          if (turn.model.equals(modelId)) {
            found.add(turn);
          }
        }
        Work.heartbeat(null);
      }
    } catch (RuntimeException error) {
      throw asPython(error);
    }
    return new ArrayList<>(found.subList(0, Math.min(most, found.size())));
  }

  @Override
  public Void warmUp(String modelId) {
    try {
      Model model = Models.find(modelId);
      if (!model.provider.local) {
        return null; // it is always loaded, and every request counts against a limit
      }
      Map<String, Object> hello = new LinkedHashMap<>();
      hello.put("role", "user");
      hello.put("content", "Hello");
      Map<String, Object> body = new LinkedHashMap<>();
      body.put("max_tokens", 1);
      body.put("messages", Arrays.asList(hello));
      Work.heartbeat(null);
      String url = model.url + "/chat/completions";
      Http.post(url, model.headers(), Models.json(model.prepared(body)), LONGEST_ANSWER, RerunImpl::alive).orRaise();
      return null;
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  @Override
  public Try tryTurn(TryRequest request) {
    try {
      return tried(request);
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  @Override
  public Verdict judge(JudgeRequest request) {
    try {
      PostRecord post = History.readPost(client(), request.ref.workflowId, request.ref.number);
      List<Turn> found = History.turns(post);
      // Python counts a place below zero from the end, and so does this.
      int place = request.ref.turn - 1 < 0 ? request.ref.turn - 1 + found.size() : request.ref.turn - 1;
      if (place < 0 || place >= found.size()) {
        throw ApplicationFailure.newFailure("list index out of range", "IndexError");
      }
      Work.heartbeat(null);
      return compareByReading(post.text, found.get(place).said, request.full, RerunImpl::alive);
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  @Override
  public String currentDefault() {
    try {
      return Text.str(Models.defaultChoice().get("model"));
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  @Override
  public Map<String, String> offeredModels() {
    try {
      return named(Models.offered());
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  @Override
  public Map<String, String> modelsToCheck() {
    try {
      return named(Models.checked());
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  @Override
  public Void setDefault(DefaultChoice choice) {
    try {
      Models.choose(choice.model, choice.why, System.currentTimeMillis() / 1000.0);
      return null;
    } catch (RuntimeException error) {
      throw asPython(error);
    }
  }

  /**
   * Describe the answer the judge has to give: it sorts into named outcomes instead of saying yes or no, and gives its
   * reason first.
   *
   * @return The JSON schema of the answer.
   */
  public static Map<String, Object> judgeShape() {
    Map<String, Object> why = new LinkedHashMap<>();
    why.put("type", "string");
    why.put("minLength", 1);
    why.put("maxLength", 200);
    Map<String, Object> pair = new LinkedHashMap<>();
    pair.put("type", "string");
    pair.put("enum", Arrays.asList(AGREE, "contradict", "incomplete"));
    Map<String, Object> properties = new LinkedHashMap<>();
    properties.put("why", why);
    properties.put("pair", pair);
    Map<String, Object> shape = new LinkedHashMap<>();
    shape.put("type", "object");
    shape.put("additionalProperties", false);
    shape.put("required", Arrays.asList("why", "pair"));
    shape.put("properties", properties);
    return shape;
  }

  /**
   * Let the first model in the list read two choices and sort them.
   *
   * @param asked What the person wrote.
   * @param then The recorded choice.
   * @param now The other one, with all it was given.
   * @param waiting What to do twice a second while the judge's answer is awaited.
   * @return Whether they amount to the same step, and why.
   */
  public static Verdict compareByReading(String asked, Said then, String now, Runnable waiting) {
    String prompt = then.tools.isEmpty() ? JUDGE_ANSWERS : JUDGE_TOOLS;
    String data = "The person asked:\n" + asked + "\n\nTHEN:\n" + Text.first(then.full(), MOST_KEPT) + "\n\nNOW:\n"
        + now;
    Map<String, Object> answer = Models.ask(Models.helper(), prompt, data, judgeShape(), waiting);
    return new Verdict(AGREE.equals(answer.get("pair")), Text.str(answer.get("why")));
  }

  /**
   * Say what a turn was, without its input.
   *
   * @param turn The turn.
   * @param ref Where it is.
   * @param asked What the person wrote.
   * @return The turn's facts.
   */
  public static TurnFacts facts(Turn turn, TurnRef ref, String asked) {
    TurnFacts facts = new TurnFacts();
    facts.ref = ref;
    facts.asked = Text.first(asked, MOST_SHOWN);
    facts.action = turn.said.action();
    facts.shown = Text.first(turn.said.shown(), MOST_SHOWN);
    if (turn.call != null) {
      facts.model = turn.call.model;
      facts.seconds = turn.call.seconds;
      facts.first = turn.call.first;
      facts.tokensIn = turn.call.tokensIn;
      facts.tokensOut = turn.call.tokensOut;
    } else {
      facts.model = turn.request.containsKey("model") ? Text.str(turn.request.get("model")) : "";
    }
    return facts;
  }

  /**
   * Compare what a model chose now with the recorded choice, and write both down.
   *
   * @param result The try, with its model and its times.
   * @param then The recorded choice.
   * @param now What the model chose now.
   * @return The same try, with the choice and whether it is the recorded step.
   */
  public static Try compared(Try result, Said then, Said now) {
    result.action = now.action();
    result.shown = Text.first(now.shown(), MOST_SHOWN);
    result.full = Text.first(now.full(), MOST_KEPT);
    Boolean same = Analysis.matches(then, now);
    if (same != null) {
      result.same = same ? "yes" : "no";
      result.why = same ? "The same, word for word." : "Then: " + then.action() + ". Now: " + now.action() + ".";
    }
    return result;
  }

  /** List a post's turns, or none when Temporal has removed the record. */
  private static List<TurnFacts> recorded(String workflowId, int number) {
    PostRecord post;
    try {
      post = History.readPost(client(), workflowId, number);
    } catch (RuntimeException error) {
      if (!History.notFound(error)) {
        throw error;
      }
      return new ArrayList<>();
    }
    List<TurnFacts> listed = new ArrayList<>();
    for (Turn turn : History.turns(post)) {
      listed.add(facts(turn, new TurnRef(workflowId, number, turn.number), post.text));
    }
    return listed;
  }

  /** Give one recorded input to one model, and time the answer. */
  private static Try tried(TryRequest request) {
    List<Turn> found = History.turns(History.readPost(client(), request.ref.workflowId, request.ref.number));
    if (request.ref.turn <= 0 || request.ref.turn > found.size()) {
      throw ApplicationFailure.newNonRetryableFailure(
          request.ref.workflowId + " has no turn " + request.ref.turn, "NoSuchTurn");
    }
    Turn turn = found.get(request.ref.turn - 1);
    Model model = Models.find(request.model);
    Try result = new Try(model.id);
    Stream.Answer answer = new Stream.Answer();
    double[] first = new double[1];
    RuntimeException[] unreadable = new RuntimeException[1];
    long began = System.nanoTime();
    Runnable waiting =
        () -> {
          alive();
          if (since(began) >= LONGEST_ANSWER) {
            throw new TooSlow();
          }
        };
    Work.heartbeat(null);
    try {
      // The request goes out the way the harness sends it, and the answer is read as it is written.
      Http.stream(
              model.url + "/chat/completions",
              model.headers(),
              Models.json(model.prepared(turn.request)),
              CONNECT_SECONDS,
              line -> {
                try {
                  if (answer.take(line) && first[0] == 0) {
                    first[0] = since(began);
                  }
                } catch (RuntimeException wrong) {
                  unreadable[0] = wrong;
                  throw wrong;
                }
              },
              waiting)
          .orRaise();
    } catch (TooSlow slow) {
      result.error = "It had not finished after " + LONGEST_ANSWER + " s.";
      result.why = result.error;
      result.same = "no";
      result.seconds = LONGEST_ANSWER;
      return result;
    } catch (Http.StatusError error) {
      if (!REFUSED.contains(error.status)) {
        throw error;
      }
      // The model cannot take this input: that is its result.
      result.error = "Its server refused the input: HTTP " + error.status + ".";
      result.why = result.error;
      result.same = "no";
      return result;
    } catch (Http.TransportError error) {
      throw unreadable[0] != null ? unreadable[0] : error;
    }
    result.seconds = since(began);
    result.first = first[0];
    result.tokensIn = answer.tokensIn;
    result.tokensOut = answer.tokensOut;
    List<ToolCall> tools = new ArrayList<>();
    for (Stream.AskedTool tool : answer.tools) {
      tools.add(new ToolCall(tool.name, tool.arguments));
    }
    return compared(result, turn.said, new Said(Text.strip(answer.text), tools));
  }

  /**
   * List models as the workflows want them: what people call each, by its id.
   *
   * <p>A workflow gets them in the order of the ids, whichever language ran the step: that is the order in which
   * the workers of both languages write the names of a mapping ({@code blocks.Connect}).
   */
  private static Map<String, String> named(List<Model> models) {
    Map<String, String> names = new LinkedHashMap<>();
    for (Model model : models) {
      names.put(model.id, model.name());
    }
    return names;
  }

  /**
   * Give a failure the type it has when the step runs in Python: the name of the error Python raises for it.
   *
   * @param error What went wrong in a step.
   * @return The failure to throw.
   */
  private static RuntimeException asPython(RuntimeException error) {
    if (error instanceof Models.Problem) {
      return ApplicationFailure.newFailure(error.getMessage(), ((Models.Problem) error).kind());
    }
    if (History.notFound(error)) {
      for (Throwable cause = error; cause != null; cause = cause.getCause()) {
        if (cause instanceof StatusRuntimeException) {
          String said = ((StatusRuntimeException) cause).getStatus().getDescription();
          return ApplicationFailure.newFailure(said == null ? error.getMessage() : said, "RPCError");
        }
      }
      return ApplicationFailure.newFailure(error.getMessage(), "RPCError");
    }
    return ActivitiesImpl.asPython(error);
  }

  /** Tell Temporal that this step is alive, and hear of a cancel. */
  private static void alive() {
    Work.heartbeat(null);
  }

  private static double since(long began) {
    return (System.nanoTime() - began) / 1e9;
  }

  private static WorkflowClient client() {
    return Activity.getExecutionContext().getWorkflowClient();
  }
}
