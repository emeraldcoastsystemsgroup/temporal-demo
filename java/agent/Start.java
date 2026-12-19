/*
 * Post a message to the agent, from a terminal. `agent/start.py` in Java.
 *
 *     ./bin/java agent.Start "Write a program that prints the first ten primes, and run it"
 *     ./bin/java agent.Start --chat 1216101500 "And headsets?"        the next post of a conversation
 *     ./bin/java agent.Start --model ollama-model "Are laptops in stock?"
 *     ./bin/java agent.Start --queue agent "Are laptops in stock?"    let Python's workers answer
 *
 * An agent worker (`./bin/java agent.Worker`) must be running; `shop order` and `shop decide` also need the
 * privileged one (`./bin/java agent.Worker --privileged`), and the orders they place an order worker.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.Conversation;
import blocks.Args;
import blocks.Connect;
import io.temporal.api.enums.v1.WorkflowIdConflictPolicy;
import io.temporal.api.enums.v1.WorkflowIdReusePolicy;
import io.temporal.client.UpdateOptions;
import io.temporal.client.WithStartWorkflowOperation;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowUpdateStage;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;

/** The program that posts one message and prints the answer. */
public final class Start {
  /** The name of the memo's one entry. */
  public static final String TITLE = "title";

  /** How many characters of a post it keeps. */
  public static final int TITLE_LENGTH = 100;

  /** The options that take a value, so the word after one of them is not taken for the post. */
  private static final List<String> VALUED = Arrays.asList("--chat", "--model", "--queue");

  private Start() {}

  /**
   * Make the memo of a conversation: its first words.
   *
   * <p>Temporal returns a workflow's memo with every search result, so a list of conversations needs no other read.
   *
   * @param text What the person wrote first.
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
   * Send a post to its conversation's workflow, and start that workflow if it is not running.
   *
   * <p>One atomic call, update-with-start: the conversation and its first post arrive together, or not at all. A
   * conversation that has ended is not started over.
   *
   * @param client The connection to Temporal.
   * @param chat The conversation's id.
   * @param text What the person wrote.
   * @param model The model that should answer. Empty for the default.
   * @param taskQueue The queue a new conversation is started on: {@code Shared.TASK_QUEUE} for Java's workers,
   *     {@code Shared.PYTHON_TASK_QUEUE} for Python's.
   * @return The post's number.
   */
  public static int post(WorkflowClient client, String chat, String text, String model, String taskQueue) {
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
        conversation::post, text, model, update,
        new WithStartWorkflowOperation<>(conversation::run, new Conversation(chat)));
  }

  /**
   * Post one message and print the answer.
   *
   * @param line The command line: the post's text, and --chat, --model and --queue.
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
            .option("--chat", null, "continue this conversation")
            .option("--model", "", "a model's id; default: the chosen default")
            .option("--queue", Shared.TASK_QUEUE, "the task queue: " + Shared.PYTHON_TASK_QUEUE + " is Python's")
            .parse(options.toArray(new String[0]));
    if (texts.isEmpty()) {
      refuse("the following arguments are required: text");
    }
    if (texts.size() > 1) {
      refuse("unrecognized arguments: " + String.join(" ", texts.subList(1, texts.size())));
    }
    WorkflowClient client = Connect.connect();
    String namespace = client.getOptions().getNamespace();
    String chat = args.given("--chat") ? args.text("--chat") : newChat();
    String model = Models.find(args.text("--model")).id;
    int number = post(client, chat, texts.get(0), model, args.text("--queue"));
    System.out.println("conversation " + chat + ": " + Connect.workflowUrl(namespace, Shared.conversationId(chat)));
    System.out.println("post " + number + ": " + Connect.workflowUrl(namespace, Shared.postId(chat, number)));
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
      boolean theirs = entry.get("post") instanceof Number && ((Number) entry.get("post")).intValue() == number;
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
