/*
 * What the agent's workflows, its steps and its starter share: names, settings and the values that travel.
 * `agent/shared.py` in Java.
 *
 * The same harness is wrapped in two ways:
 *
 *     view           the workflow is          the activity is
 *     from inside    one post                 one agentic turn: a model call and its tools
 *     from outside   the whole conversation   one post, from the question to the response
 *
 * The harness, its sandbox and its way out to the models are one set of programs for both languages
 * (`python -m agent.harness`). A step in Java reaches them as a step in Python does: through the same socket files.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import blocks.Runner;
import blocks.Settings;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import io.temporal.common.converter.JacksonJsonPayloadConverter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** What both views, the harness's client and the starter agree on. */
public final class Shared {
  /** The task queue the Python workers poll. A run started there is carried out by Python. */
  public static final String PYTHON_TASK_QUEUE = "agent";

  /** The task queue both views run on in Java. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /** The view in which one post is a workflow and each agentic turn a step. */
  public static final String INSIDE = "inside";

  /** The view in which the whole conversation is a workflow and each post a step. */
  public static final String OUTSIDE = "outside";

  /**
   * The harness's files, and the switch below. Not part of any workflow's state. The variable {@code AGENT_STATE} names
   * another folder, for the harness and for the workers of both languages.
   */
  public static final Path STATE_DIR = Settings.state("agent");

  /** While this file exists, calls to the model are answered with a 503, so you can watch them being retried. */
  public static final Path MODEL_DOWN = STATE_DIR.resolve("model-down");

  /** The agent's workspaces: one folder for each conversation. The sandbox sees them as {@code /work}. */
  public static final Path WORKSPACES = STATE_DIR.resolve("work");

  /** The harness's API. A socket file, so only this computer's user can reach it. */
  public static final Path HARNESS_SOCKET = STATE_DIR.resolve("run").resolve("harness.sock");

  /** Where the harnesses that are programs are started from ({@code agent/runner.py}). No sandbox sees it. */
  public static final Path RUNNER_SOCKET = STATE_DIR.resolve("runner.sock");

  /** How a conversation names a post that a person stopped. */
  public static final String STOPPED = "stopped";

  /** What a conversation shows for such a post. */
  public static final String STOPPED_TEXT = "You stopped this answer.";

  /** The lines of a conversation that somebody said. The others tell what became of a post. */
  public static final Set<String> SAID = Collections.unmodifiableSet(new HashSet<>(Arrays.asList("user", "assistant")));

  /** The harness that comes with this project. It answers every post that names no other one. */
  public static final String OPENCODE_ID = "opencode";

  /** Harnesses that start every post afresh, and get the whole conversation so far as text. */
  public static final Set<String> FORGETFUL = Collections.singleton("cline");

  /** How many characters of a conversation one harness hands over to another. The newest count. */
  public static final int MOST_HANDED_OVER = 20_000;

  /** What the agent is told when a person says no. */
  public static final String DECLINED = "The person declined this. Do not try it again.";

  /** A post is stopped after this many agentic turns. A model can go round in circles; a budget ends that. */
  public static final int MAX_TURNS = 25;

  /** How long a person has to answer before the agent's request is declined. */
  public static final int APPROVAL_SECONDS = 600;

  /** Reads and writes the values below as they travel: a field named {@code tokensIn} is {@code tokens_in} in JSON. */
  public static final ObjectMapper JSON =
      JacksonJsonPayloadConverter.newDefaultObjectMapper().setPropertyNamingStrategy(
          PropertyNamingStrategies.SNAKE_CASE);

  private Shared() {}

  /** One message from a person, and the input of the workflow that answers it. */
  public static final class Post {
    /** The conversation, for example 1216101500. */
    public String chat = "";

    /** Which post of its conversation this is, counted from 1. */
    public int number;

    /** What the person wrote. */
    public String text = "";

    /** Where Temporal goes round the agent: {@code inside} or {@code outside}. */
    public String view = INSIDE;

    /** The model that answers it. Empty for the harness's default. */
    public String model = "";

    /** The harness that answers it. Empty for the one that comes with the project. */
    public String harness = "";

    /** What was said before that this harness does not know, as {@code handedOver} writes it. */
    public String before = "";

    /** Make an empty post, for the converter to fill. */
    public Post() {}

    /**
     * Make a post seen from inside, for the default model and harness.
     *
     * @param chat The conversation.
     * @param number Which post of the conversation it is.
     * @param text What the person wrote.
     */
    public Post(String chat, int number, String text) {
      this.chat = chat;
      this.number = number;
      this.text = text;
    }

    /**
     * Say what the harness gets: the text, after anything it has missed.
     *
     * @return The text for the harness.
     */
    public String prompt() {
      return before + text;
    }

    /**
     * Name the post: post-1216101500-2 is the second post of its conversation. From inside, this is the workflow's
     * id.
     *
     * @return The post's id.
     */
    public String id() {
      return "post-" + chat + "-" + number;
    }

    /**
     * Name the conversation as the harness knows it. The harness keeps the conversation's memory.
     *
     * @return The harness's id for the conversation.
     */
    public String session() {
      return "ses_" + view + "_" + chat;
    }

    /**
     * Find the folder the agent works in: the conversation's own, so its files never mix with another's.
     *
     * @return The folder.
     */
    public Path workspace() {
      return WORKSPACES.resolve(view + "-" + chat);
    }

    /**
     * Name this message as the harness knows it. Sending the same id again does not add the message again.
     *
     * @return The harness's id for the message.
     */
    public String messageId() {
      return "msg_" + view + "_" + chat + "_" + number;
    }
  }

  /** Something the agent may only do if a person agrees. */
  public static final class Ask {
    /** The harness's id for the question. */
    public String id = "";

    /** What the agent wants to do, in words. */
    public String what = "";

    /** Make an empty question, for the converter to fill. */
    public Ask() {}

    /**
     * Make a question.
     *
     * @param id The harness's id for it.
     * @param what What the agent wants to do.
     */
    public Ask(String id, String what) {
      this.id = id;
      this.what = what;
    }
  }

  /**
   * What the person decided about an {@code Ask}. It travels as {@code id} and {@code approved}.
   *
   * <p>Its fields are read through methods, where every other value here has public fields: the list that compares
   * the two languages ({@code blocks.Contract}) names a value by its class's name alone, and the name {@code Answer}
   * there is the model's answer in {@code Stream}.
   */
  public static final class Answer {
    @JsonProperty private String id = "";
    @JsonProperty private boolean approved;

    /** Make an empty answer, for the converter to fill. */
    public Answer() {}

    /**
     * Make an answer.
     *
     * @param id The id of the question it answers.
     * @param approved Whether the person agreed.
     */
    public Answer(String id, boolean approved) {
      this.id = id;
      this.approved = approved;
    }

    /**
     * Name the question this answers.
     *
     * @return The question's id.
     */
    public String id() {
      return id;
    }

    /**
     * Say what the person decided.
     *
     * @return True when the person agreed.
     */
    public boolean approved() {
      return approved;
    }
  }

  /** The input of either activity. {@code turn} is used from inside only. */
  public static final class Step {
    /** The post being answered. */
    public Post post;

    /** Which agentic turn of the post this is, counted from 1. */
    public int turn = 1;

    /** What a person decided since the step was asked for the last time. */
    public List<Answer> answers = new ArrayList<>();

    /** Make an empty step, for the converter to fill. */
    public Step() {}

    /**
     * Make a step without answers.
     *
     * @param post The post being answered.
     * @param turn Which agentic turn it is.
     */
    public Step(Post post, int turn) {
      this.post = post;
      this.turn = turn;
    }
  }

  /** A tool the model used in a turn, what came back, and how long it took. */
  public static final class ToolUse {
    /** The tool's name, the same whichever harness ran it. */
    public String name = "";

    /** What it was given: the command, the file's name, or all of it. */
    public String input = "";

    /** What came back. */
    public String output = "";

    /** Whether it worked. */
    public boolean ok;

    /** When it began, in Unix seconds. Zero when the harness did not say. */
    public double began;

    /** How long it took, the time a person needed to allow it included. */
    public double seconds;

    /** Make an empty one, for its fields to be filled. */
    public ToolUse() {}
  }

  /** One call of the model, and how long it took. Temporal stores it, so the times can be compared later. */
  public static final class ModelCall {
    /** The model's id. */
    public String model = "";

    /** When the request left the harness, in Unix seconds. */
    public double began;

    /** Seconds until the first word. Until then the model reads the context. */
    public double first;

    /** Seconds until the last one. */
    public double seconds;

    /** The tokens the model read. */
    public int tokensIn;

    /** The tokens the model wrote. */
    public int tokensOut;

    /** Make an empty one, for its fields to be filled. */
    public ModelCall() {}
  }

  /**
   * What either activity returns, and Temporal stores.
   *
   * <p>{@code context} is what the model was sent, as the text of the request, unchanged. It is stored and shown;
   * nothing reads it back into the agent.
   */
  public static final class Outcome {
    /** more: the agent wants another turn. done: it has answered. asks: a person must decide first. */
    public String status = "";

    /** What the model was sent. */
    public String context = "";

    /** What the model answered in words. */
    public String response = "";

    /** The tools the model used. */
    public List<ToolUse> tools = new ArrayList<>();

    /** What the agent wants a person to allow. */
    public List<Ask> asks = new ArrayList<>();

    /** How many calls of the model it took. */
    public int modelCalls;

    /** The tokens the model read, over all calls. */
    public int tokensIn;

    /** The tokens the model wrote, over all calls. */
    public int tokensOut;

    /** Each call of the model by itself. The numbers above are their sums. */
    public List<ModelCall> calls = new ArrayList<>();

    /** Make an empty one, for its fields to be filled. */
    public Outcome() {}
  }

  /** The result of a post: the response, and what it took. */
  public static final class Reply {
    /** The response. */
    public String text = "";

    /** How many agentic turns it took. */
    public int turns;

    /** The tokens the model read. */
    public int tokensIn;

    /** The tokens the model wrote. */
    public int tokensOut;

    /** Make an empty one, for its fields to be filled. */
    public Reply() {}
  }

  /** One line of a conversation as a person sees it. */
  public static final class Entry {
    /** {@code user}, {@code assistant}, {@code error} or {@code stopped}. */
    public String kind = "";

    /** What was said. */
    public String text = "";

    /** The number of the post it belongs to. */
    public int post;

    /** The model that was asked to answer. */
    public String model = "";

    /** The harness that was asked to answer. */
    public String harness = "";

    /** Make an empty line, for the converter to fill. */
    public Entry() {}

    /**
     * Make a line.
     *
     * @param kind {@code user}, {@code assistant}, {@code error} or {@code stopped}.
     * @param text What was said.
     * @param post The number of the post it belongs to.
     * @param model The model that was asked to answer.
     * @param harness The harness that was asked to answer.
     */
    public Entry(String kind, String text, int post, String model, String harness) {
      this.kind = kind;
      this.text = text;
      this.post = post;
      this.model = model;
      this.harness = harness;
    }
  }

  /** What the conversation's workflow remembers, and hands to its next run. The harness remembers the rest. */
  public static final class Conversation {
    /** The conversation's id. */
    public String chat = "";

    /** How many posts it has had. */
    public int posts;

    /** What was said, and what became of each post. */
    public List<Entry> log = new ArrayList<>();

    /** After how many seconds without a post the conversation ends. */
    public int idleTimeoutSeconds = 86_400;

    /** Make an empty conversation, for the converter to fill. */
    public Conversation() {}

    /**
     * Make a new conversation.
     *
     * @param chat The conversation's id.
     */
    public Conversation(String chat) {
      this.chat = chat;
    }
  }

  /**
   * Name the workflow of a conversation seen from outside.
   *
   * @param chat The conversation's id.
   * @return The workflow's id.
   */
  public static String conversationId(String chat) {
    return "chat-" + chat;
  }

  /**
   * Write down what a harness has missed of a conversation, for a post that it answers next.
   *
   * <p>Each harness remembers its own posts. When another one goes on with the conversation, it has to be told the
   * rest.
   *
   * @param log The conversation so far.
   * @param harness The harness that goes on.
   * @return What comes before the next post's text. Nothing when the harness was there all along.
   */
  public static String handedOver(List<Entry> log, String harness) {
    String wanted = harness.isEmpty() ? OPENCODE_ID : harness;
    int known = -1;
    if (!FORGETFUL.contains(harness)) {
      for (int place = 0; place < log.size(); place++) {
        String spoke = log.get(place).harness;
        if ((spoke == null || spoke.isEmpty() ? OPENCODE_ID : spoke).equals(wanted)) {
          known = place;
        }
      }
    }
    List<String> lines = new ArrayList<>();
    for (Entry entry : log.subList(known + 1, log.size())) {
      if (SAID.contains(entry.kind)) {
        lines.add((entry.kind.equals("user") ? "The person" : "The assistant") + ": " + entry.text);
      }
    }
    if (lines.isEmpty()) {
      return "";
    }
    String said = Text.last(String.join("\n\n", lines), MOST_HANDED_OVER);
    return "## The conversation so far\n\n" + said + "\n\n## The person's next message\n\n";
  }
}
