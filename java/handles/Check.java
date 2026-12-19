/*
 * What the tests run to compare the sealed store and the workflow in Java with Python's:
 * `tests/test_handles_languages.py`.
 *
 *     ./bin/java handles.Check seal < cases.jsonl       seal a text under an agent's active key
 *     ./bin/java handles.Check open < cases.jsonl       open a handle with an agent's keyring, or say why not
 *     ./bin/java handles.Check replay < cases.jsonl     replay a recorded history, with no key at all
 *
 * Each line that goes in is one case as JSON ({"agent": "a", "text": "..."}, {"agent": "b", "ref": {...}},
 * {"history": "<file>"}), and one line of JSON comes out for it. The keyrings are those of the environment, as a
 * worker's are.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package handles;

import agent.Shared.BlobRef;
import agent.Text;
import blocks.Connect;
import com.google.protobuf.util.JsonFormat;
import io.temporal.client.WorkflowClient;
import io.temporal.common.WorkflowExecutionHistory;
import io.temporal.failure.ApplicationFailure;
import io.temporal.worker.WorkerFactory;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;

/** The program the tests run. */
public final class Check {
  private Check() {}

  /**
   * Do one of the checks on every line that comes in.
   *
   * @param line The check's name.
   * @throws IOException The cases cannot be read.
   */
  public static void main(String[] line) throws IOException {
    String check = line.length == 0 ? "" : line[0];
    if (!check.equals("seal") && !check.equals("open") && !check.equals("replay")) {
      System.err.println("usage: handles.Check seal | open | replay");
      System.exit(2);
    }
    PrintStream out = new PrintStream(System.out, false, "UTF-8");
    BufferedReader given = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    for (String text = given.readLine(); text != null; text = given.readLine()) {
      Map<String, Object> input = Text.map(Text.parse(text));
      Map<String, Object> result = new LinkedHashMap<>();
      if (check.equals("seal")) {
        byte[] plain = String.valueOf(input.get("text")).getBytes(StandardCharsets.UTF_8);
        result.put("ref", Sealed.put(plain, Keys.load(String.valueOf(input.get("agent")))));
      } else if (check.equals("open")) {
        BlobRef ref = agent.Shared.JSON.convertValue(input.get("ref"), BlobRef.class);
        try {
          byte[] plain = Sealed.get(ref, Keys.load(String.valueOf(input.get("agent"))));
          result.put("text", new String(plain, StandardCharsets.UTF_8));
        } catch (ApplicationFailure refused) {
          result.put("refused", refused.getType());
          result.put("message", refused.getOriginalMessage());
        }
      } else {
        result.put("replay", replay(String.valueOf(input.get("history"))));
      }
      out.println(agent.Shared.JSON.writeValueAsString(result));
    }
    out.flush();
    System.exit(0);
  }

  /** Replay a history file with this language's workflow: nothing when it replays, else why not. */
  private static String replay(String file) throws IOException {
    String text = new String(Files.readAllBytes(Paths.get(file)), StandardCharsets.UTF_8);
    // The file is the service's own JSON of a history, read by the protocol's own reader (see agent.Check).
    io.temporal.api.history.v1.History.Builder events = io.temporal.api.history.v1.History.newBuilder();
    JsonFormat.parser().ignoringUnknownFields().merge(text, events);
    WorkflowExecutionHistory history = new WorkflowExecutionHistory(events.build());
    // A replay runs no step and opens no handle, but the SDK asks the service what it can do before it replays.
    WorkflowClient client = Connect.connect();
    // A worker that is never started: it only lends its way of running workflow code to the replay. It has no step and
    // no keyring.
    io.temporal.worker.Worker worker = WorkerFactory.newInstance(client).newWorker("replay");
    worker.registerWorkflowImplementationTypes(HandleWorkflowImpl.class);
    try {
      worker.replayWorkflowExecution(history);
      return "";
    } catch (Exception failed) {
      return String.valueOf(failed.getMessage());
    } finally {
      client.getWorkflowServiceStubs().shutdownNow();
    }
  }
}
