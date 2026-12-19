/*
 * What the agent's workflows, activities, worker and starter share: names, settings and the values that travel.
 * `agent/shared.py` in Java.
 *
 * The workflow runs the agentic loop itself:
 *
 *     ConversationWorkflow     the conversation, chat-<chat>. Each post is a child workflow
 *     PostWorkflow             one post, post-<chat>-<number>: ask the model, run the tools it asks for, ask again,
 *                              until it answers
 *     call_model               an activity: one request to the model
 *     run_tool                 an activity: one ordinary tool, in the conversation's sandbox
 *     shop_order, shop_decide  activities on a task queue of their own, agent-privileged, after a person agreed
 *
 * Large values do not travel in the history: the model's context and long tool output are kept in `Blobs`, and only a
 * `BlobRef` and a short preview are passed. The values have the fields of Python's dataclasses, in Python's order, and
 * travel under Python's names.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import blocks.Runner;
import blocks.Settings;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import io.temporal.common.converter.JacksonJsonPayloadConverter;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** What the workflows, the activities, the worker and the starter agree on. */
public final class Shared {
  /** The task queue the Python workers poll. A run started there is carried out by Python. */
  public static final String PYTHON_TASK_QUEUE = "agent";

  /** The task queue of the agent's workflows, its model calls and its ordinary tools, in Java. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /** The privileged task queue of the Python workers. Only its own worker serves it. */
  public static final String PYTHON_PRIVILEGED_QUEUE = "agent-privileged";

  /** The task queue of the tools that change something in the order system, in Java: {@code agent-privileged-java}. */
  public static final String PRIVILEGED_QUEUE = privilegedQueue(TASK_QUEUE);

  /**
   * The agent's files: the workspaces, the stored values and the switch below. Not part of any workflow's state. The
   * variable {@code AGENT_STATE} names another folder, for the workers of both languages.
   */
  public static final Path STATE_DIR = Settings.state("agent");

  /** While this file exists, calls to the model are answered with a 503, so you can watch them being retried. */
  public static final Path MODEL_DOWN = STATE_DIR.resolve("model-down");

  /** The agent's workspaces: one folder for each conversation. The sandbox sees it as {@code /work}. */
  public static final Path WORKSPACES = STATE_DIR.resolve("work");

  /** How a conversation names a post that a person stopped. */
  public static final String STOPPED = "stopped";

  /** What a conversation shows for such a post. */
  public static final String STOPPED_TEXT = "You stopped this answer.";

  /** What the model is told when a person says no, or nobody answers in time. */
  public static final String DECLINED = "The person declined this. Do not try it again.";

  /** A post is stopped after this many calls of the model. A model can go round in circles; a budget ends that. */
  public static final int MAX_TURNS = 25;

  /** How long a person has to answer before the agent's request is declined. */
  public static final int APPROVAL_SECONDS = 600;

  /**
   * The most characters of a tool's output, or of a tool call's arguments, that travel in the history. The rest is
   * kept in {@code Blobs}, and the history holds a reference to it.
   */
  public static final int PREVIEW = 4000;

  /** Reads and writes the values below as they travel: a field named {@code tokensIn} is {@code tokens_in} in JSON. */
  public static final ObjectMapper JSON =
      JacksonJsonPayloadConverter.newDefaultObjectMapper().setPropertyNamingStrategy(
          PropertyNamingStrategies.SNAKE_CASE);

  private Shared() {}

  /**
   * Name the privileged task queue that goes with the agent's task queue.
   *
   * <p>{@code agent} has {@code agent-privileged}, and this language's {@code agent-java} has
   * {@code agent-privileged-java}.
   *
   * @param queue The task queue of the agent's ordinary steps.
   * @return The task queue of its privileged steps.
   */
  public static String privilegedQueue(String queue) {
    if (queue.startsWith(PYTHON_TASK_QUEUE)) {
      return PYTHON_PRIVILEGED_QUEUE + queue.substring(PYTHON_TASK_QUEUE.length());
    }
    return queue + "-privileged";
  }

  /** Where a large value is kept: its SHA-256 in hex, the key epoch it is sealed with, and the conversation. */
  public static final class BlobRef {
    /** The value's SHA-256, in hex. It is the value's name. */
    public String cid = "";

    /** 0: in the clear, as the agent's own values are. {@code handles} seals under epoch n, the key {@code epoch-n}. */
    public int keyEpoch;

    /** The conversation the value belongs to. Each conversation's values are in a folder of their own. */
    public String scope = "";

    /** Make an empty reference, for the converter to fill. */
    public BlobRef() {}

    /**
     * Make a reference.
     *
     * @param cid The value's SHA-256, in hex.
     * @param keyEpoch The key epoch it is sealed with.
     * @param scope The conversation it belongs to.
     */
    public BlobRef(String cid, int keyEpoch, String scope) {
      this.cid = cid;
      this.keyEpoch = keyEpoch;
      this.scope = scope;
    }
  }

  /** One message from a person: the input of the {@code PostWorkflow} that answers it. */
  public static final class Post {
    /** The conversation, for example 1216101500. */
    public String chat = "";

    /** Which post of its conversation this is, counted from 1. */
    public int number;

    /** What the person wrote. */
    public String text = "";

    /** The model that answers it. Empty for the default. */
    public String model = "";

    /** The conversation so far, as the model reads it: every message before this post. Null for the first post. */
    public BlobRef context;

    /** Make an empty post, for the converter to fill. */
    public Post() {}

    /**
     * Make a post.
     *
     * @param chat The conversation.
     * @param number Which post of the conversation it is.
     * @param text What the person wrote.
     * @param model The model that answers it. Empty for the default.
     * @param context The conversation so far, or null for the first post.
     */
    public Post(String chat, int number, String text, String model, BlobRef context) {
      this.chat = chat;
      this.number = number;
      this.text = text;
      this.model = model;
      this.context = context;
    }

    /**
     * Name the post: post-1216101500-2 is the second post of its conversation, and the id of its workflow.
     *
     * @return The post's id.
     */
    public String id() {
      return postId(chat, number);
    }
  }

  /** A tool the model asked for. The arguments are JSON, as the model wrote them. */
  public static final class ToolCall {
    /** The tool's name, as the model called it. */
    public String name = "";

    /** What it was given: JSON, as text. Its beginning, when {@code full} holds all of it. */
    public String arguments = "";

    /** The model's id for the call. The tool's result answers it under the same id. */
    public String id = "";

    /** All of the arguments, when they are longer than {@code PREVIEW}. Then {@code arguments} is their beginning. */
    public BlobRef full;

    /** Make an empty call, for the converter to fill. */
    public ToolCall() {}

    /**
     * Make a call without an id, as a comparison writes down what a model chose.
     *
     * @param name The tool's name.
     * @param arguments What it was given.
     */
    public ToolCall(String name, String arguments) {
      this(name, arguments, "", null);
    }

    /**
     * Make a call.
     *
     * @param name The tool's name.
     * @param arguments What it was given, or its beginning.
     * @param id The model's id for the call.
     * @param full All of the arguments, or null when {@code arguments} is all of them.
     */
    public ToolCall(String name, String arguments, String id, BlobRef full) {
      this.name = name;
      this.arguments = arguments;
      this.id = id;
      this.full = full;
    }
  }

  /** A tool the model used, what came back, and how long it took: the result of a tool's activity. */
  public static final class ToolUse {
    /** The tool's name, as {@code Actions.plain} says it. */
    public String name = "";

    /** What it was given, in a few words: the command, or the file's name. */
    public String input = "";

    /** What came back, at most {@code PREVIEW} characters of it. */
    public String output = "";

    /** Whether it worked. */
    public boolean ok;

    /** When it began, in Unix seconds. */
    public double began;

    /** How long it took, the time a person needed to allow it included. */
    public double seconds;

    /** The id of the model's call that it answers. */
    public String id = "";

    /** All of the output, when it is longer than {@code PREVIEW}. */
    public BlobRef full;

    /** Make an empty one, for the converter to fill. */
    public ToolUse() {}

    /**
     * Make one.
     *
     * @param name The tool's name.
     * @param input What it was given, in a few words.
     * @param output What came back, or its beginning.
     * @param ok Whether it worked.
     * @param id The id of the model's call that it answers.
     */
    public ToolUse(String name, String input, String output, boolean ok, String id) {
      this.name = name;
      this.input = input;
      this.output = output;
      this.ok = ok;
      this.id = id;
    }
  }

  /** The input of a tool's activity: the conversation it works in, and the call. */
  public static final class ToolRequest {
    /** The conversation, whose workspace the tool works in. */
    public String chat = "";

    /** The call. */
    public ToolCall call;

    /** Make an empty one, for the converter to fill. */
    public ToolRequest() {}

    /**
     * Make one.
     *
     * @param chat The conversation.
     * @param call The call.
     */
    public ToolRequest(String chat, ToolCall call) {
      this.chat = chat;
      this.call = call;
    }
  }

  /** One call of the model, and how long it took. Temporal stores it, so the times can be compared later. */
  public static final class ModelCall {
    /** The model's id. */
    public String model = "";

    /** When the request left the worker, in Unix seconds. */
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

  /** The input of {@code call_model}: where the conversation is, and what is new since the model's last answer. */
  public static final class ModelRequest {
    /** The conversation. */
    public String chat = "";

    /** The post's number. */
    public int number;

    /** The call's number in the post, from 1. */
    public int turn;

    /** The model. Empty for the default. */
    public String model = "";

    /** Every message so far. Null before the first post's first call. */
    public BlobRef context;

    /** What the person wrote, in a post's first call. Empty in the calls after it. */
    public String asked = "";

    /** What the tools gave that the model asked for in its last answer. */
    public List<ToolUse> results = new ArrayList<>();

    /** Make an empty one, for the converter to fill. */
    public ModelRequest() {}

    /**
     * Make one.
     *
     * @param chat The conversation.
     * @param number The post's number.
     * @param turn The call's number in the post.
     * @param model The model. Empty for the default.
     * @param context Every message so far, or null.
     * @param asked What the person wrote, or nothing after the first call.
     * @param results What the tools gave.
     */
    public ModelRequest(
        String chat, int number, int turn, String model, BlobRef context, String asked, List<ToolUse> results) {
      this.chat = chat;
      this.number = number;
      this.turn = turn;
      this.model = model;
      this.context = context;
      this.asked = asked;
      this.results = results;
    }
  }

  /** The result of {@code call_model}: what the model answered, and where its context now is. */
  public static final class ModelReply {
    /** What it wrote in words. */
    public String text = "";

    /** The tools it asks for. None when it has answered the person. */
    public List<ToolCall> tools = new ArrayList<>();

    /** What it thought before it answered, at most {@code PREVIEW} characters of it. */
    public String thinking = "";

    /** The request exactly as it was sent: the instructions, the tools on offer and every message. */
    public BlobRef sent;

    /** Every message after this call: the ones it was sent, and its own answer. */
    public BlobRef context;

    /** How long the call took, and its tokens. */
    public ModelCall call;

    /** Make an empty one, for the converter to fill. */
    public ModelReply() {}
  }

  /** The result of a post: the response, what it took, and the conversation as the next post continues it. */
  public static final class Reply {
    /** The response. */
    public String text = "";

    /** How many calls of the model it took. */
    public int turns;

    /** The tokens the model read. */
    public int tokensIn;

    /** The tokens the model wrote. */
    public int tokensOut;

    /** Every message the model has read, its last answer included. */
    public BlobRef context;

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

    /** Make an empty line, for the converter to fill. */
    public Entry() {}

    /**
     * Make a line.
     *
     * @param kind {@code user}, {@code assistant}, {@code error} or {@code stopped}.
     * @param text What was said.
     * @param post The number of the post it belongs to.
     * @param model The model that was asked to answer.
     */
    public Entry(String kind, String text, int post, String model) {
      this.kind = kind;
      this.text = text;
      this.post = post;
      this.model = model;
    }
  }

  /** What the conversation's workflow remembers, and hands to its next run. */
  public static final class Conversation {
    /** The conversation's id. */
    public String chat = "";

    /** How many posts it has had. */
    public int posts;

    /** What was said, and what became of each post. */
    public List<Entry> log = new ArrayList<>();

    /** After how many seconds without a post the conversation ends. */
    public int idleTimeoutSeconds = 86_400;

    /** Every message the model has read so far, for the next post. */
    public BlobRef context;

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
   * Name the workflow of a conversation.
   *
   * @param chat The conversation's id.
   * @return The workflow's id.
   */
  public static String conversationId(String chat) {
    return "chat-" + chat;
  }

  /**
   * Name the workflow of one post.
   *
   * @param chat The conversation's id.
   * @param number The post's number, from 1.
   * @return The workflow's id.
   */
  public static String postId(String chat, int number) {
    return "post-" + chat + "-" + number;
  }

  /**
   * Find a conversation's workspace.
   *
   * @param chat The conversation's id.
   * @return The folder.
   */
  public static Path workspace(String chat) {
    return WORKSPACES.resolve(chat);
  }
}
