/*
 * Will this change break a process that is already running? Replay its history against the new code and see.
 * `releases/check.py` in Java.
 *
 *     ./bin/java releases.Check <workflow id>
 *
 * A replay runs only workflow code, against recorded results: no activity runs, nothing is sent, and it takes
 * milliseconds. Run in a pipeline over a sample of real histories, it stops a breaking release before it ships.
 *
 * The history must be one that Java's code wrote. An invoice that ran on a Python worker is checked with
 * `python -m releases.check`: the two SDKs note what a workflow did in different ways.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package releases;

import blocks.Connect;
import io.temporal.client.WorkflowClient;
import io.temporal.common.WorkflowExecutionHistory;
import io.temporal.worker.WorkerFactory;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The program that replays one invoice's history against each version of the code. */
public final class Check {
  /** How the SDK begins a sentence about code that does not do what a history says: the name of Temporal's rule. */
  public static final String NOT_THE_SAME = "[TMPRL1100]";

  /** The versions of the code to try a history against. */
  public static final Map<String, Class<? extends InvoiceWorkflow>> CANDIDATES = candidates();

  private Check() {}

  /**
   * Try a history on one version of the code.
   *
   * @param client The connection whose converter reads the history's values. A replay asks the service nothing.
   * @param history The process's recorded history.
   * @param code The code to try it on.
   * @return Null when the code can continue this process, otherwise the reason it cannot.
   */
  public static String replay(
      WorkflowClient client, WorkflowExecutionHistory history, Class<? extends InvoiceWorkflow> code) {
    // A worker that is never started: it only lends its way of running workflow code to the replay.
    io.temporal.worker.Worker worker = WorkerFactory.newInstance(client).newWorker("replay");
    worker.registerWorkflowImplementationTypes(code);
    try {
      worker.replayWorkflowExecution(history);
      return null;
    } catch (Exception failed) {
      return reason(String.valueOf(failed.getMessage()));
    }
  }

  /**
   * Find the one useful sentence of a long nested error.
   *
   * <p>The SDK's error holds the replay's own failure after {@code error=}, with its stack trace on the lines below.
   * That
   * failure says what did not match twice, the second time exactly, and ends with numbers of the replay in braces.
   *
   * @param text The error's whole text.
   * @return The sentence that says which recorded event the code did not ask for. It begins with {@code [TMPRL1100]},
   * the
   *     name Temporal's rules have for code that no longer does what its history says.
   */
  static String reason(String text) {
    Matcher failure = Pattern.compile("error=([^\\n]*)").matcher(text);
    String line = failure.find() ? failure.group(1) : text;
    int numbers = line.lastIndexOf(" {");
    String said = (numbers > 0 ? line.substring(0, numbers) : line).trim();
    int exactly = said.lastIndexOf(NOT_THE_SAME);
    said = exactly > 0 ? said.substring(exactly) : said;
    return said.endsWith(".") ? said.substring(0, said.length() - 1) : said;
  }

  /**
   * Replay one workflow's history against every candidate.
   *
   * @param line The command line: the workflow's id.
   */
  public static void main(String[] line) {
    if (line.length != 1 || line[0].startsWith("-")) {
      System.err.println("error: the following arguments are required: workflow_id");
      System.exit(2);
    }
    WorkflowClient client = Connect.connect();
    WorkflowExecutionHistory history = client.fetchHistory(line[0]);
    for (Map.Entry<String, Class<? extends InvoiceWorkflow>> candidate : CANDIDATES.entrySet()) {
      String reason = replay(client, history, candidate.getValue());
      String verdict = reason == null ? "safe" : "BREAKS IT: " + reason;
      System.out.println(String.format("%-30s %s", candidate.getKey(), verdict));
    }
    System.exit(0);
  }

  private static Map<String, Class<? extends InvoiceWorkflow>> candidates() {
    Map<String, Class<? extends InvoiceWorkflow>> candidates = new LinkedHashMap<>();
    candidates.put("Version 1, unchanged", V1.class);
    candidates.put("Version 2, dropped in place", V2.class);
    candidates.put("Version 2, patched", V2Patched.class);
    return Collections.unmodifiableMap(candidates);
  }
}
