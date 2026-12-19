/*
 * Read a model's answer as it is written, piece by piece, whichever server writes it. `agent/stream.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** The pieces of a chat-completions stream, added up. */
public final class Stream {
  /** How a line of a chat-completions stream begins. */
  public static final String PREFIX = "data:";

  private Stream() {}

  /** A tool the model asks for. Its arguments are JSON, as text. */
  public static final class AskedTool {
    /** The call's id, which the tool's result repeats. */
    public String id = "";

    /** The tool's name. */
    public String name = "";

    /** What it is given. */
    public String arguments = "";

    /** Make an empty one, for its fields to be filled. */
    public AskedTool() {}
  }

  /** A model's answer, as far as it has come. */
  public static final class Answer {
    /** What it wrote in words. */
    public String text = "";

    /** What it wrote while thinking, when the server shows that. */
    public String thinking = "";

    /** The tools it asked for. */
    public List<AskedTool> tools = new ArrayList<>();

    /** How many tokens it read. */
    public int tokensIn;

    /** How many tokens it wrote. */
    public int tokensOut;

    /** How many of {@code tokensIn} the server remembered from an earlier request. */
    public int cached;

    /** What the server said went wrong. */
    public String error = "";

    /** Whether the answer is complete. */
    public boolean finished;

    /** Make an empty one, for its fields to be filled. */
    public Answer() {}

    /**
     * Add one line of the stream.
     *
     * @param line The line.
     * @return Whether the model said anything in it: text, thinking, or part of a tool call.
     */
    public boolean take(String line) {
      if (!line.startsWith(PREFIX)) {
        return false;
      }
      String data = Text.strip(line.substring(PREFIX.length()));
      if (data.equals("[DONE]")) {
        finished = true;
        return false;
      }
      Map<String, Object> piece = Text.map(Text.parse(data));
      Object wrong = piece.get("error");
      if (Text.truthy(wrong)) {
        boolean detailed = wrong instanceof Map && Text.map(wrong).containsKey("message");
        error = Text.str(detailed ? Text.map(wrong).get("message") : wrong);
      }
      if (Text.truthy(piece.get("usage"))) {
        Map<String, Object> usage = Text.map(piece.get("usage"));
        tokensIn = whole(usage.get("prompt_tokens"));
        tokensOut = whole(usage.get("completion_tokens"));
        cached = whole(Text.map(usage.get("prompt_tokens_details")).get("cached_tokens"));
      }
      boolean said = false;
      for (Object each : Text.list(piece.get("choices"))) {
        Map<String, Object> choice = Text.map(each);
        said = add(Text.map(choice.get("delta"))) || said;
        finished = finished || Text.truthy(choice.get("finish_reason"));
      }
      return said;
    }

    /** Add one piece, and say whether the model said anything in it. */
    private boolean add(Map<String, Object> delta) {
      text += words(delta.get("content"));
      Object reasoning =
          Text.truthy(delta.get("reasoning_content")) ? delta.get("reasoning_content") : delta.get("reasoning");
      thinking += words(reasoning);
      for (Object each : Text.list(delta.get("tool_calls"))) {
        Map<String, Object> part = Text.map(each);
        Map<String, Object> asked = Text.map(part.get("function"));
        // A server that sends each call in one piece does not count them.
        int place = part.get("index") == null ? tools.size() : whole(part.get("index"));
        while (tools.size() <= place) {
          tools.add(new AskedTool());
        }
        AskedTool tool = tools.get(place);
        tool.id = tool.id.isEmpty() ? words(part.get("id")) : tool.id;
        tool.name += words(asked.get("name"));
        tool.arguments += words(asked.get("arguments"));
      }
      for (String key : new String[] {"content", "reasoning", "reasoning_content", "tool_calls"}) {
        if (Text.truthy(delta.get(key))) {
          return true;
        }
      }
      return false;
    }

    /** Read text that may be missing. */
    private static String words(Object value) {
      return Text.truthy(value) ? String.valueOf(value) : "";
    }

    /** Read a count that may be missing. */
    private static int whole(Object value) {
      return value instanceof Number ? ((Number) value).intValue() : 0;
    }
  }
}
