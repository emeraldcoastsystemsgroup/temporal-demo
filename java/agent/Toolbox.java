/*
 * The tools the model is offered, described as the chat-completions API wants them, and which of them need a person.
 * `agent/toolbox.py` in Java.
 *
 * Four tools work in the conversation's workspace, inside its sandbox: `shell`, `read_file`, `write_file` and
 * `list_files`. The fifth, `shop`, is the order system. Looking something up there is an ordinary tool; `shop order`
 * and `shop decide` change something, so a person is asked first, and they run on a task queue of their own whose
 * worker alone may do that.
 *
 * Nothing here does any work, so the workflow uses it too: `ActivitiesImpl` carries the tools out.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.ToolCall;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The tools on offer, and what a call of one asks for. */
public final class Toolbox {
  /** The tool that runs a command in bash. */
  public static final String SHELL = "shell";

  /** The tool that reads a file of the workspace. */
  public static final String READ = "read_file";

  /** The tool that writes a file of the workspace. */
  public static final String WRITE = "write_file";

  /** The tool that lists the files of the workspace. */
  public static final String LIST = "list_files";

  /** The tool that is the order system. */
  public static final String SHOP = "shop";

  /** The order system's commands that only look something up. */
  public static final List<String> READ_ONLY = Collections.unmodifiableList(Arrays.asList("stock", "recent", "status"));

  /** The order system's commands that change something. A person is asked first, and they run elsewhere. */
  public static final List<String> PRIVILEGED = Collections.unmodifiableList(Arrays.asList("order", "decide"));

  /** What the model is offered, in every request. */
  public static final List<Map<String, Object>> TOOLS = Collections.unmodifiableList(tools());

  private Toolbox() {}

  private static List<Map<String, Object>> tools() {
    List<Map<String, Object>> made = new ArrayList<>();
    made.add(tool(SHELL,
        "Run a command in bash in the workspace, without network, and return what it prints. Python is python3.",
        "command", "The command line."));
    made.add(tool(READ, "Read a file of the workspace.", "path", "The file's name, for example primes.py."));
    made.add(tool(WRITE, "Write a file in the workspace, replacing what was in it.",
        "path", "The file's name, for example primes.py.", "content", "All of the file."));
    made.add(tool(LIST, "List the files of the workspace.", "path", "Optional: a folder in it. Empty for all of it."));
    made.add(tool(SHOP,
        "Use the company's order system: stock <item> | recent | status <id> | order <item> <total in dollars> | "
            + "decide <id> approve|reject. A person is asked before order and decide.",
        "command", "The command and its arguments, for example: stock laptop"));
    return made;
  }

  /**
   * Describe one tool whose arguments are all text.
   *
   * @param name Its name.
   * @param says What it does, for the model.
   * @param fields Each argument's name, followed by what it is. One whose words begin with "Optional" may be left out.
   * @return The description.
   */
  private static Map<String, Object> tool(String name, String says, String... fields) {
    Map<String, Object> properties = new LinkedHashMap<>();
    List<String> required = new ArrayList<>();
    for (int at = 0; at < fields.length; at += 2) {
      Map<String, Object> field = new LinkedHashMap<>();
      field.put("type", "string");
      field.put("description", fields[at + 1]);
      properties.put(fields[at], field);
      if (!fields[at + 1].startsWith("Optional")) {
        required.add(fields[at]);
      }
    }
    Map<String, Object> parameters = new LinkedHashMap<>();
    parameters.put("type", "object");
    parameters.put("properties", properties);
    parameters.put("required", required);
    Map<String, Object> function = new LinkedHashMap<>();
    function.put("name", name);
    function.put("description", says);
    function.put("parameters", parameters);
    Map<String, Object> described = new LinkedHashMap<>();
    described.put("type", "function");
    described.put("function", function);
    return Collections.unmodifiableMap(described);
  }

  /**
   * Read a call's arguments.
   *
   * @param call The call, with its arguments as the model wrote them.
   * @return The arguments. Arguments that are not a JSON object are none.
   */
  public static Map<String, Object> arguments(ToolCall call) {
    try {
      Object given = Text.parse(call.arguments);
      return given instanceof Map ? Text.map(given) : new LinkedHashMap<String, Object>();
    } catch (Text.NotJson unreadable) {
      return new LinkedHashMap<>();
    }
  }

  /**
   * Read one argument as text, as Python's {@code str(given.get(name) or "")} does.
   *
   * @param given The arguments.
   * @param name The argument's name.
   * @return Its text, or nothing.
   */
  public static String text(Map<String, Object> given, String name) {
    Object value = given.get(name);
    return Text.truthy(value) ? Text.str(value) : "";
  }

  /**
   * Split an order system command into its words.
   *
   * @param call The call of {@code shop}.
   * @return The command and its arguments.
   */
  public static List<String> shopWords(ToolCall call) {
    return Text.words(text(arguments(call), "command"));
  }

  /**
   * Tell whether a call changes something in the order system, so that a person has to agree first.
   *
   * @param call The call.
   * @return Whether it is {@code shop order} or {@code shop decide}.
   */
  public static boolean privileged(ToolCall call) {
    List<String> words = SHOP.equals(call.name) ? shopWords(call) : new ArrayList<String>();
    return !words.isEmpty() && PRIVILEGED.contains(words.get(0));
  }

  /**
   * Write what a person is asked before a privileged call runs.
   *
   * @param call The call.
   * @return The question.
   */
  public static String question(ToolCall call) {
    return "The agent wants to run: shop " + String.join(" ", shopWords(call));
  }
}
