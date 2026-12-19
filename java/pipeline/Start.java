/*
 * Run one contract through the five steps. This is what your web app, API or scheduler would call. `pipeline/start.py`
 * in Java.
 *
 *     ./bin/java pipeline.Start acme
 *
 * The workflow id is a business key (`contract-<customer>`). Temporal refuses a second *running* workflow with the
 * same id, so a double-click cannot start the process twice while the first is open.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package pipeline;

import blocks.Connect;
import blocks.Numbers;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The program that runs one contract. */
public final class Start {
  private Start() {}

  /**
   * Start the five-step process for one customer and wait for the final record.
   *
   * @param client The connection to Temporal.
   * @param customer The customer's name.
   * @param taskQueue The queue it is started on: {@code FiveStepProcess.TASK_QUEUE} for Java's worker,
   *     {@code FiveStepProcess.PYTHON_TASK_QUEUE} for Python's.
   * @return The final record.
   */
  public static Map<String, Object> runContract(WorkflowClient client, String customer, String taskQueue) {
    WorkflowOptions options =
        WorkflowOptions.newBuilder().setWorkflowId("contract-" + customer).setTaskQueue(taskQueue).build();
    Map<String, Object> initialData = new LinkedHashMap<>();
    initialData.put("customer", customer);
    return client.newWorkflowStub(FiveStepProcess.class, options).run(initialData);
  }

  /**
   * Run one contract from the command line and print the final record.
   *
   * @param line The command line: the customer's name, {@code acme} when there is none.
   */
  public static void main(String[] line) {
    String customer = line.length > 0 ? line[0] : "acme";
    System.out.println("result: " + written(runContract(Connect.connect(), customer, FiveStepProcess.TASK_QUEUE)));
    System.exit(0);
  }

  /**
   * Write a value the way Python prints it, so the record reads the same from both start programs:
   * {@code {'customer': 'acme', 'credit_score': 720, 'price': 1200.0, 'sent': True}}.
   *
   * @param value A record, a list, a text, a number, true or false, or null.
   * @return Its text.
   */
  static String written(Object value) {
    if (value == null) {
      return "None";
    }
    if (value instanceof Boolean) {
      return (Boolean) value ? "True" : "False";
    }
    if (value instanceof Double || value instanceof Float) {
      return Numbers.repr(((Number) value).doubleValue());
    }
    if (value instanceof CharSequence) {
      return quoted(value.toString());
    }
    if (value instanceof Map) {
      List<String> fields = new ArrayList<>();
      for (Map.Entry<?, ?> field : ((Map<?, ?>) value).entrySet()) {
        fields.add(written(field.getKey()) + ": " + written(field.getValue()));
      }
      return "{" + String.join(", ", fields) + "}";
    }
    if (value instanceof Iterable) {
      List<String> entries = new ArrayList<>();
      for (Object entry : (Iterable<?>) value) {
        entries.add(written(entry));
      }
      return "[" + String.join(", ", entries) + "]";
    }
    return String.valueOf(value);
  }

  /**
   * Put a text in quotes as Python does: single ones, or double ones when the text has a single quote and no double
   * one, and a backslash before what would end the text or cannot be seen.
   */
  private static String quoted(String text) {
    char quote = text.indexOf('\'') >= 0 && text.indexOf('"') < 0 ? '"' : '\'';
    StringBuilder said = new StringBuilder().append(quote);
    text.codePoints()
        .forEach(
            point -> {
              if (point == quote || point == '\\') {
                said.append('\\').appendCodePoint(point);
              } else if (point == '\n') {
                said.append("\\n");
              } else if (point == '\r') {
                said.append("\\r");
              } else if (point == '\t') {
                said.append("\\t");
              } else if (seen(point)) {
                said.appendCodePoint(point);
              } else if (point < 0x100) {
                said.append(String.format("\\x%02x", point));
              } else {
                said.append(String.format(point < 0x10000 ? "\\u%04x" : "\\U%08x", point));
              }
            });
    return said.append(quote).toString();
  }

  /**
   * Say whether Python prints a character as it is. It does not for a character that controls, formats or separates,
   * or that belongs to nobody. A character this Java does not know yet counts as one that is seen: Python may know it.
   */
  private static boolean seen(int point) {
    if (point == ' ') {
      return true;
    }
    switch (Character.getType(point)) {
      case Character.CONTROL:
      case Character.FORMAT:
      case Character.SURROGATE:
      case Character.PRIVATE_USE:
      case Character.LINE_SEPARATOR:
      case Character.PARAGRAPH_SEPARATOR:
      case Character.SPACE_SEPARATOR:
        return false;
      default:
        return true;
    }
  }
}
