/*
 * The actions the model can choose from, named in the same words whichever harness carries one out. The part of
 * `agent/actions.py` that a step uses, in Java.
 *
 * The model's choice is random: the same input can lead to another action. What it can choose is not: it is a list,
 * written down here. That makes a choice something to count and to compare. How each action can end is counted by
 * the Performance page alone, and stays in `agent/actions.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** A tool call in plain words, and the action it stands for. */
public final class Actions {
  /** What the harnesses call the same tool. An action has one name, whoever carries it out. */
  private static final Map<String, List<String>> TOOLS = new LinkedHashMap<>();

  /** Where a tool's input has the part that says it all: the command, or the file's name. */
  private static final List<String> INPUTS =
      Collections.unmodifiableList(Arrays.asList("command", "cmd", "commands", "CommandLine", "path", "Path", "files"));

  /** The action of a turn without tools: the model answers the person. */
  public static final String ANSWER = "answer";

  /** Every action with how the model asks for it: a pattern for the tool's name and its input. The first fits. */
  private static final Map<String, Pattern> ACTIONS = new LinkedHashMap<>();

  static {
    TOOLS.put("shell", Arrays.asList("shell", "exec_command", "run_commands", "run_command"));
    TOOLS.put("read", Arrays.asList("read", "read_files", "read_file"));
    TOOLS.put("grep", Arrays.asList("grep", "search_codebase"));
    TOOLS.put("write", Arrays.asList("write", "write_file"));
    TOOLS.put("edit", Arrays.asList("edit", "edit_file", "editor"));
    ACTIONS.put("check stock", Pattern.compile("shell: shop stock\\b"));
    ACTIONS.put("place an order", Pattern.compile("shell: shop order\\b"));
    ACTIONS.put("decide on a request", Pattern.compile("shell: shop decide\\b"));
    ACTIONS.put("look up a process", Pattern.compile("shell: shop status\\b"));
    ACTIONS.put("list processes", Pattern.compile("shell: shop recent\\b"));
    ACTIONS.put("write a file", Pattern.compile("(write|edit): "));
    ACTIONS.put("look in files", Pattern.compile("(read|glob|grep): "));
    ACTIONS.put("run a program", Pattern.compile("shell: "));
  }

  private Actions() {}

  /**
   * Say what a tool call does, in the same words for every harness.
   *
   * @param name The tool's name.
   * @param arguments Its input, as the harness has it: an object, or JSON as text.
   * @return The tool's common name, and the command, the file's name or, for any other tool, the whole input.
   */
  public static String[] plain(String name, Object arguments) {
    String common = name;
    for (Map.Entry<String, List<String>> tool : TOOLS.entrySet()) {
      if (tool.getValue().contains(name)) {
        common = tool.getKey();
        break;
      }
    }
    Object given = arguments;
    if (arguments instanceof String) {
      try {
        given = Text.parse((String) arguments);
      } catch (Text.NotJson plainText) {
        return new String[] {common, (String) arguments};
      }
    }
    if (!(given instanceof Map)) {
      return new String[] {common, Text.str(given)};
    }
    Map<String, Object> object = Text.map(given);
    Object main = null;
    for (String key : INPUTS) {
      if (Text.truthy(object.get(key))) {
        main = object.get(key);
        break;
      }
    }
    if (main instanceof List) {
      List<String> entries = new ArrayList<>();
      for (Object entry : (List<?>) main) {
        entries.add(one(entry));
      }
      main = String.join("\n", entries);
    }
    if (Text.truthy(main)) {
      return new String[] {common, Text.str(main)};
    }
    return new String[] {common, arguments instanceof String ? (String) arguments : Text.dumps(given, false)};
  }

  /** Write one entry of a tool that takes several: a command with its arguments, or a file. */
  private static String one(Object entry) {
    if (!(entry instanceof Map)) {
      return Text.str(entry);
    }
    Map<String, Object> object = Text.map(entry);
    List<String> words = new ArrayList<>();
    Object first = Text.truthy(object.get("command")) ? object.get("command") : object.get("path");
    words.add(Text.truthy(first) ? Text.str(first) : "");
    for (Object word : Text.list(object.get("args"))) {
      words.add(Text.str(word));
    }
    return String.join(" ", words);
  }

  /**
   * Name the action a tool call stands for.
   *
   * @param name The tool's name.
   * @param given Its input: a command, a file's name, or JSON.
   * @return The action's name. A tool that fits none is an action of its own, named as the tool.
   */
  public static String actionOf(String name, String given) {
    String asked = name + ": " + given;
    for (Map.Entry<String, Pattern> action : ACTIONS.entrySet()) {
      if (action.getValue().matcher(asked).lookingAt()) {
        return action.getKey();
      }
    }
    return name;
  }
}
