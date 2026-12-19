/*
 * Post a message to the agent, from a terminal. `agent/start.py` in Java.
 *
 *     ./bin/java agent.Start "Write a program that prints the first ten primes, and run it"
 *     ./bin/java agent.Start --view outside "Are laptops in stock?"
 *     ./bin/java agent.Start --chat 1216101500 --number 2 "And headsets?"      the second post of a conversation
 *     ./bin/java agent.Start --harness codex --model gpt-oss-120b "Are laptops in stock?"
 *     ./bin/java agent.Start --queue agent "Are laptops in stock?"             let Python's workers answer
 *
 * The harness (`python -m agent.harness`) and an agent worker (`./bin/java agent.Worker`) must be running. The `shop`
 * commands also need an order worker.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.History.Activity;
import agent.History.PostRecord;
import agent.Shared.Conversation;
import agent.Shared.Entry;
import agent.Shared.Post;
import agent.Shared.Reply;
import blocks.Args;
import blocks.Connect;
import blocks.Settings;
import io.temporal.api.enums.v1.WorkflowIdConflictPolicy;
import io.temporal.api.enums.v1.WorkflowIdReusePolicy;
import io.temporal.client.UpdateOptions;
import io.temporal.client.WithStartWorkflowOperation;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.client.WorkflowUpdateStage;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;

/** The program that posts one message and prints the response. */
public final class Start {
  /** The name of the memo's one entry. */
  public static final String TITLE = "title";

  /** How many characters of a post it keeps. */
  public static final int TITLE_LENGTH = 100;

  /** The harnesses a post can name. {@code python -m agent.harness} runs them for the workers of both languages. */
  public static final List<String> HARNESSES =
      Collections.unmodifiableList(Arrays.asList(Shared.OPENCODE_ID, "codex", "cline", "antigravity"));

  private static final List<String> VIEWS = Arrays.asList(Shared.INSIDE, Shared.OUTSIDE);

  /** The options that take a value, so the word after one of them is not taken for the post. */
  private static final List<String> VALUED = Arrays.asList("--view", "--chat", "--number", "--model", "--harness",
      "--queue");

  private Start() {}

  /**
   * Make the memo of a workflow that answers people: its first words.
   *
   * <p>Temporal returns a workflow's memo with every search result, so a list of conversations needs no other read.
   *
   * @param text What the person wrote.
   * @return The memo.
   */
  public static Map<String, Object> titleMemo(String text) {
    return Collections.singletonMap(TITLE, Text.first(String.join(" ", Text.words(text)), TITLE_LENGTH));
  }

  /**
   * Make the number of a new conversation, from the clock.
   *
   * @return The month, the day and the time of day, in digits.
   */
  public static String newChat() {
    return new SimpleDateFormat("MMddHHmmss").format(new Date());
  }

  /**
   * Start a workflow for a post. The same post cannot be started twice.
   *
   * @param client The connection to Temporal.
   * @param post The post being answered.
   * @param taskQueue The queue it is started on: {@code Shared.TASK_QUEUE} for Java's workers, {@code
   * Shared.PYTHON_TASK_QUEUE}
   *     for Python's.
   * @return The started workflow.
   */
  public static PostWorkflow postInside(WorkflowClient client, Post post, String taskQueue) {
    WorkflowOptions options =
        WorkflowOptions.newBuilder()
            .setWorkflowId(post.id())
            .setTaskQueue(taskQueue)
            .setWorkflowIdReusePolicy(WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE)
            .setMemo(titleMemo(post.text))
            .build();
    PostWorkflow workflow = client.newWorkflowStub(PostWorkflow.class, options);
    WorkflowClient.start(workflow::run, post);
    return workflow;
  }

  /**
   * Send a post to its conversation's workflow, and start that workflow if it is not running.
   *
   * <p>One atomic call, update-with-start: the conversation and its first post arrive together, or not at all. A
   * conversation that has ended is not started over.
   *
   * @param client The connection to Temporal.
   * @param chat The conversation's id.
   * @param text What the person wrote.
   * @param model The model that should answer. Empty for the harness's default.
   * @param harness The harness that should answer. Empty for the one that comes with the project.
   * @param taskQueue The queue a new conversation is started on.
   * @return The post's number.
   */
  public static int postOutside(
      WorkflowClient client, String chat, String text, String model, String harness, String taskQueue) {
    WorkflowOptions options =
        WorkflowOptions.newBuilder()
            .setWorkflowId(Shared.conversationId(chat))
            .setTaskQueue(taskQueue)
            .setWorkflowIdConflictPolicy(WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING)
            .setWorkflowIdReusePolicy(WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE)
            .setMemo(titleMemo(text))
            .build();
    ConversationWorkflow conversation = client.newWorkflowStub(ConversationWorkflow.class, options);
    UpdateOptions<Integer> update =
        UpdateOptions.<Integer>newBuilder().setWaitForStage(WorkflowUpdateStage.COMPLETED).build();
    return WorkflowClient.executeUpdateWithStart(
        conversation::post, text, model, harness, update, new WithStartWorkflowOperation<>(conversation::run,
            new Conversation(chat)));
  }

  /**
   * Read the earlier posts of a conversation that is seen from inside.
   *
   * @param client The connection to Temporal.
   * @param chat The conversation's id.
   * @param number The number of the post that comes next.
   * @return What was said before it, oldest first.
   */
  public static List<Entry> saidBefore(WorkflowClient client, String chat, int number) {
    List<Entry> log = new ArrayList<>();
    for (int earlier = 1; earlier < number; earlier++) {
      PostRecord post = History.readPost(client, new Post(chat, earlier, "").id(), earlier);
      log.add(new Entry("user", post.text, earlier, "", post.harness));
      String answer = "";
      for (int place = post.activities.size() - 1; place >= 0; place--) {
        Activity step = post.activities.get(place);
        if (step.outcome != null) {
          answer = step.outcome.response;
          break;
        }
      }
      log.add(new Entry(answer.isEmpty() ? "error" : "assistant", answer, earlier, "", post.harness));
    }
    return log;
  }

  /**
   * Find a harness by its id.
   *
   * @param harnessId The harness's id. Empty for the default: {@code AGENT_HARNESS}, or the one that comes with the
   * project.
   * @return The id.
   */
  private static String harness(String harnessId) {
    String wanted = harnessId.isEmpty() ? Settings.setting("AGENT_HARNESS", Shared.OPENCODE_ID) : harnessId;
    if (!HARNESSES.contains(wanted)) {
      throw new IllegalArgumentException("there is no harness " + wanted);
    }
    return wanted;
  }

  /**
   * Post one message and print the response.
   *
   * @param line The command line: the post's text, and --view, --chat, --number, --model, --harness and --queue.
   */
  public static void main(String[] line) {
    List<String> texts = new ArrayList<>();
    List<String> options = new ArrayList<>();
    for (int at = 0; at < line.length; at++) {
      if (!line[at].startsWith("-")) {
        texts.add(line[at]);
        continue;
      }
      options.add(line[at]);
      if (VALUED.contains(line[at]) && at + 1 < line.length) {
        options.add(line[++at]);
      }
    }
    Args args =
        new Args("Post one message to the agent.\n\npositional arguments:\n  text")
            .option("--view", Shared.INSIDE, "inside or outside")
            .option("--chat", null, "continue this conversation")
            .option("--number", "1", "from inside: which post of the conversation this is")
            .option("--model", "", "a model's id; default: the chosen default")
            .option("--harness", "", "opencode, codex, cline or antigravity; default: AGENT_HARNESS")
            .option("--queue", Shared.TASK_QUEUE, "the task queue: " + Shared.PYTHON_TASK_QUEUE + " is Python's")
            .parse(options.toArray(new String[0]));
    if (texts.isEmpty()) {
      refuse("the following arguments are required: text");
    }
    if (texts.size() > 1) {
      refuse("unrecognized arguments: " + String.join(" ", texts.subList(1, texts.size())));
    }
    String view = args.text("--view");
    if (!VIEWS.contains(view)) {
      refuse("argument --view: invalid choice: '" + view + "' (choose from 'inside', 'outside')");
    }
    String text = texts.get(0);
    int number = args.whole("--number");
    String queue = args.text("--queue");

    WorkflowClient client = Connect.connect();
    String namespace = client.getOptions().getNamespace();
    String chat = args.given("--chat") ? args.text("--chat") : newChat();
    String model = Models.find(args.text("--model")).id;
    String harness = harness(args.text("--harness"));
    if (view.equals(Shared.INSIDE)) {
      Post what = new Post(chat, number, text);
      what.model = model;
      what.harness = harness;
      what.before = Shared.handedOver(saidBefore(client, chat, number), harness);
      PostWorkflow post = postInside(client, what, queue);
      System.out.println("conversation " + chat + ": " + Connect.workflowUrl(namespace, what.id()));
      System.out.println(WorkflowStub.fromTyped(post).getResult(Reply.class).text);
      System.exit(0);
    }
    int posted = postOutside(client, chat, text, model, harness, queue);
    System.out.println("conversation " + chat + ": " + Connect.workflowUrl(namespace, Shared.conversationId(chat)));
    ConversationWorkflow conversation = client.newWorkflowStub(ConversationWorkflow.class, Shared.conversationId(chat));
    Map<String, Object> state = conversation.state();
    while (Text.truthy(state.get("busy"))) {
      try {
        Thread.sleep(1000);
      } catch (InterruptedException stopped) {
        Thread.currentThread().interrupt();
        System.exit(130);
      }
      state = conversation.state();
    }
    for (Object each : Text.list(state.get("log"))) {
      Map<String, Object> entry = Text.map(each);
      boolean theirs = entry.get("post") instanceof Number && ((Number) entry.get("post")).intValue() == posted;
      if (theirs && !"user".equals(entry.get("kind"))) {
        System.out.println(entry.get("text"));
        break;
      }
    }
    System.exit(0);
  }

  /** Say what is wrong with the command line and end the program with status 2, as {@code argparse} does. */
  private static void refuse(String why) {
    System.err.println("error: " + why);
    System.exit(2);
  }
}
