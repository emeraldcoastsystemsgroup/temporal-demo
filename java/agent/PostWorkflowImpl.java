/*
 * The agentic loop, run by Temporal itself: `PostWorkflow` of `agent/workflows.py` in Java.
 *
 * Ask the model, run each tool it asks for, give it what came back, and ask again, until it answers without a tool.
 * Each model call is an activity and each tool is one, so the history has a record of every step, a crash repeats
 * only the step it cut off, and Temporal's retry policy covers a model that is down.
 *
 * A tool that changes something in the order system waits for a person first (`HumanTask`), and then runs on a task
 * queue of its own. Nobody answering is a no, and the model is told so.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.ModelReply;
import agent.Shared.ModelRequest;
import agent.Shared.Post;
import agent.Shared.Reply;
import agent.Shared.ToolCall;
import agent.Shared.ToolRequest;
import agent.Shared.ToolUse;
import blocks.HumanTask;
import blocks.Policy;
import io.temporal.activity.ActivityOptions;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** One post. Temporal makes an object of this class for every post, and its fields are what the run holds. */
public final class PostWorkflowImpl extends HumanTask implements PostWorkflow {
  /** The longest one model call may take, in seconds. */
  public static final int MODEL_SECONDS = 300;

  /** The longest one tool may take, in seconds. */
  public static final int TOOL_SECONDS = 150;

  /** How many characters of a tool's input its step's label shows. */
  public static final int LABEL_LENGTH = 80;

  private String stage = "starting";

  /** Make the workflow. The worker makes one for each run it carries out. */
  public PostWorkflowImpl() {}

  @Override
  public Reply run(Post post) {
    Reply reply = new Reply();
    reply.context = post.context;
    ModelRequest request =
        new ModelRequest(post.chat, post.number, 1, post.model, post.context, post.text, new ArrayList<ToolUse>());
    for (int turn = 1; turn <= Shared.MAX_TURNS; turn++) {
      stage = "turn " + turn + ": the model";
      request.turn = turn;
      Activities steps = Policy.steps(Activities.class, MODEL_SECONDS, "Agentic turn " + turn);
      ModelReply said = steps.callModel(request);
      reply.turns = turn;
      reply.text = said.text;
      reply.context = said.context;
      if (said.call != null) {
        reply.tokensIn += said.call.tokensIn;
        reply.tokensOut += said.call.tokensOut;
      }
      if (said.tools.isEmpty()) {
        stage = "answered";
        return reply;
      }
      List<ToolUse> results = new ArrayList<>();
      for (ToolCall call : said.tools) {
        results.add(use(post, turn, call));
      }
      request = new ModelRequest(post.chat, post.number, turn + 1, post.model, said.context, "", results);
    }
    throw ApplicationFailure.newFailure(
        "stopped after " + Shared.MAX_TURNS + " turns without an answer", "TooManyTurns");
  }

  /**
   * Run one tool the model asked for. One that changes something waits for a person first.
   *
   * @param post The post.
   * @param turn The model call that asked for it.
   * @param call The call.
   * @return What came back, or that the person declined.
   */
  private ToolUse use(Post post, int turn, ToolCall call) {
    String[] plain = Actions.plain(call.name, call.arguments);
    String label = Text.first(plain[0] + ": " + plain[1], LABEL_LENGTH);
    stage = "turn " + turn + ": " + label;
    ToolRequest work = new ToolRequest(post.chat, call);
    if (!Toolbox.privileged(call)) {
      return Policy.steps(Activities.class, TOOL_SECONDS, "Tool: " + label).runTool(work);
    }
    double began = Workflow.currentTimeMillis() / 1000.0;
    String choice =
        human.ask(
            Toolbox.question(call),
            Arrays.asList("approve", "decline"),
            Duration.ofSeconds(Shared.APPROVAL_SECONDS),
            "decline");
    ToolUse used;
    if (choice.equals("approve")) {
      ActivityOptions.Builder options = Policy.stepOptions(TOOL_SECONDS, "Tool: " + label);
      String elsewhere = Policy.stepsQueue();
      options.setTaskQueue(Shared.privilegedQueue(elsewhere != null ? elsewhere : Workflow.getInfo().getTaskQueue()));
      Privileged privileged = Workflow.newActivityStub(Privileged.class, options.build());
      String command = Toolbox.shopWords(call).get(0);
      used = command.equals("order") ? privileged.shopOrder(work) : privileged.shopDecide(work);
    } else {
      used = new ToolUse(plain[0], plain[1], Shared.DECLINED, false, call.id);
    }
    used.began = began;
    used.seconds = Workflow.currentTimeMillis() / 1000.0 - began;
    return used;
  }

  @Override
  public String stage() {
    return stage;
  }
}
