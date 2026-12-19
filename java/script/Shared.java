/*
 * What the release workflow, its activities, its worker and its starter share: `script/shared.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package script;

import blocks.Numbers;
import blocks.Runner;
import java.lang.reflect.Array;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/** What the release workflow and the programs around it agree on. */
public final class Shared {
  /** The task queue the Python worker polls. */
  public static final String PYTHON_TASK_QUEUE = "script";

  /** The task queue the Java worker polls. Created by the service on first use. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /** The workflow's name, the same in every language. */
  public static final String WORKFLOW = "ReleaseScriptWorkflow";

  /** The script's one rule: a version with fewer passed checks than this is not released. */
  public static final int FEWEST_CHECKS = 200;

  private Shared() {}

  /**
   * Name the run of one version: {@code script-release-2.4}.
   *
   * @param version The version.
   * @return The workflow's id.
   */
  public static String workflowId(String version) {
    return "script-release-" + version;
  }

  /**
   * Write what a run returned as Python's {@code print} writes it, so both starters print the same line.
   *
   * @param value A text, a number, a truth value, nothing, a list or a mapping.
   * @return The text as it is; anything else as {@code repr} writes it.
   */
  public static String text(Object value) {
    return value instanceof CharSequence ? value.toString() : repr(value);
  }

  /**
   * Write plain data as Python's {@code repr} does: {@code 'us-east'}, {@code 214}, {@code True}, {@code None},
   * {@code ['a', 2.5]}, {@code {'checks': 214}}.
   *
   * @param value A text, a number, a truth value, nothing, a list or a mapping.
   * @return Its text.
   */
  public static String repr(Object value) {
    if (value == null) {
      return "None";
    }
    if (value instanceof Boolean) {
      return (Boolean) value ? "True" : "False";
    }
    if (value instanceof Double || value instanceof Float) {
      return Numbers.repr(Double.parseDouble(value.toString()));
    }
    if (value instanceof CharSequence) {
      return quoted(value.toString());
    }
    List<String> parts = new ArrayList<>();
    if (value instanceof Map) {
      for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
        parts.add(repr(entry.getKey()) + ": " + repr(entry.getValue()));
      }
      return "{" + String.join(", ", parts) + "}";
    }
    if (value instanceof Collection) {
      for (Object one : (Collection<?>) value) {
        parts.add(repr(one));
      }
      return "[" + String.join(", ", parts) + "]";
    }
    if (value.getClass().isArray()) {
      for (int at = 0; at < Array.getLength(value); at++) {
        parts.add(repr(Array.get(value, at)));
      }
      return "[" + String.join(", ", parts) + "]";
    }
    return value.toString();
  }

  /**
   * Write a text in quotes as Python does: single ones, unless the text has one and no double one, and a character
   * that cannot be seen by its number.
   */
  private static String quoted(String text) {
    char quote = text.indexOf('\'') >= 0 && text.indexOf('"') < 0 ? '"' : '\'';
    StringBuilder written = new StringBuilder().append(quote);
    for (int at = 0; at < text.length(); at += Character.charCount(text.codePointAt(at))) {
      int letter = text.codePointAt(at);
      if (letter == quote || letter == '\\') {
        written.append('\\').appendCodePoint(letter);
      } else if (letter == '\n' || letter == '\r' || letter == '\t') {
        written.append(letter == '\n' ? "\\n" : letter == '\r' ? "\\r" : "\\t");
      } else if (!unseen(letter)) {
        written.appendCodePoint(letter);
      } else {
        written.append(String.format(letter < 0x100 ? "\\x%02x" : letter < 0x10000 ? "\\u%04x" : "\\U%08x", letter));
      }
    }
    return written.append(quote).toString();
  }

  /**
   * Say whether Python writes a character by its number: a control or format character, a separator other than the
   * space, half of a pair, or one for private use. A character this Java does not know is written as it is, because
   * it is more often one that Unicode has named since than one that has no meaning.
   */
  private static boolean unseen(int letter) {
    switch (Character.getType(letter)) {
      case Character.CONTROL:
      case Character.FORMAT:
      case Character.SURROGATE:
      case Character.PRIVATE_USE:
      case Character.LINE_SEPARATOR:
      case Character.PARAGRAPH_SEPARATOR:
        return true;
      case Character.SPACE_SEPARATOR:
        return letter != ' ';
      default:
        return false;
    }
  }
}
