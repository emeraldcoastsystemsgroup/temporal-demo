/*
 * What the handles workflow, its activity, its worker and its starter share: `handles/shared.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package handles;

import agent.Shared.BlobRef;
import agent.Text;
import blocks.Runner;
import blocks.Settings;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;

/** What the workflow and the programs around it agree on. */
public final class Shared {
  /** The beginning of every agent's task queue: agent a's Python worker polls {@code handles-a}. */
  public static final String PYTHON_TASK_QUEUE = "handles";

  /** The workflow's name, the same in every language. */
  public static final String WORKFLOW = "HandleWorkflow";

  /** What an agent may be called: it is part of a folder's name, a task queue's and an environment variable's. */
  public static final Pattern AGENT = Pattern.compile("[a-z][a-z0-9]{0,39}");

  /**
   * The sealed values ({@code blobs/<agent>/}) and the demo's key files ({@code keys/<agent>.key}), the folder Python
   * uses. The variable {@code HANDLES_STATE} names another one.
   */
  public static final Path STATE_DIR = Settings.state("handles");

  private Shared() {}

  /**
   * Name the task queue of one agent's Java worker: {@code handles-a-java}.
   *
   * @param agent The agent.
   * @return The task queue.
   */
  public static String taskQueue(String agent) {
    return PYTHON_TASK_QUEUE + "-" + agent + Runner.LANGUAGE;
  }

  /**
   * Name the run that works on a handle: {@code handles-a-<the first 12 of its name>}.
   *
   * @param task The handle.
   * @return The workflow's id.
   */
  public static String workflowId(BlobRef task) {
    return PYTHON_TASK_QUEUE + "-" + task.scope + "-" + task.cid.substring(0, Math.min(12, task.cid.length()));
  }

  /**
   * Do the activity's small piece of work on the plaintext: count its words and name the longest.
   *
   * @param text The plaintext.
   * @return The report, for example {@code 4 words, the longest: pancakes}.
   */
  public static String report(String text) {
    List<String> words = Text.words(text);
    String longest = "";
    for (String word : words) {
      // The first of the longest, as Python's max() keeps it; a length counted in characters, not in halves.
      if (word.codePointCount(0, word.length()) > longest.codePointCount(0, longest.length())) {
        longest = word;
      }
    }
    return words.size() + " words, the longest: " + longest;
  }
}
