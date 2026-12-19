/*
 * Start a batch: `./bin/java batch.Start --count 500`. A batch worker must be running. `batch/start.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package batch;

import batch.Shared.BatchRequest;
import blocks.Args;
import blocks.Connect;
import blocks.Numbers;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** The program that starts a batch. */
public final class Start {
  private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HHmmss");

  private Start() {}

  /**
   * Make a batch with an id that is not used yet.
   *
   * @param count How many statements to send.
   * @param atOnce How many child workflows may be open at the same time.
   * @return The request, ready for {@code startBatch}.
   */
  public static BatchRequest makeBatch(int count, int atOnce) {
    return new BatchRequest("batch-" + LocalTime.now().format(CLOCK), count, atOnce);
  }

  /**
   * Start the parent; it starts the children.
   *
   * @param client The connection to Temporal.
   * @param request The batch to send.
   * @param taskQueue The queue it is started on: {@code Shared.TASK_QUEUE} for Java's workers,
   * {@code Shared.PYTHON_TASK_QUEUE}
   *     for Python's.
   * @return The started parent workflow.
   */
  public static BatchWorkflow startBatch(WorkflowClient client, BatchRequest request, String taskQueue) {
    WorkflowOptions options =
        WorkflowOptions.newBuilder().setWorkflowId(request.batchId).setTaskQueue(taskQueue).build();
    BatchWorkflow workflow = client.newWorkflowStub(BatchWorkflow.class, options);
    WorkflowClient.start(workflow::run, request);
    return workflow;
  }

  /**
   * Start one batch from the command line and wait for it.
   *
   * @param line The command line.
   */
  public static void main(String[] line) {
    Args args =
        new Args("Send a batch of statements.")
            .option("--count", "500", "how many statements to send")
            .option("--at-once", "100", "how many statements may be open at a time")
            .option("--queue", Shared.TASK_QUEUE, "the task queue: " + Shared.PYTHON_TASK_QUEUE + " is Python's")
            .parse(line);
    WorkflowClient client = Connect.connect();
    BatchRequest request = makeBatch(args.whole("--count"), args.whole("--at-once"));
    BatchWorkflow workflow = startBatch(client, request, args.text("--queue"));
    String page = Connect.workflowUrl(client.getOptions().getNamespace(), request.batchId);
    System.out.println("started " + request.batchId + ": " + page);
    System.out.println(asPython(WorkflowStub.fromTyped(workflow).getResult(Map.class)));
    System.exit(0);
  }

  /**
   * Write a result the way Python prints it: {@code {'failed': 0, 'failed_numbers': [], 'sent': 500}}.
   *
   * @param value A value that came as JSON: a dictionary, a list, a text, a number, true, false or nothing.
   * @return Its text.
   */
  static String asPython(Object value) {
    if (value instanceof Map) {
      List<String> entries = new ArrayList<>();
      for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
        entries.add(asPython(entry.getKey()) + ": " + asPython(entry.getValue()));
      }
      return "{" + String.join(", ", entries) + "}";
    }
    if (value instanceof List) {
      List<String> items = new ArrayList<>();
      for (Object item : (List<?>) value) {
        items.add(asPython(item));
      }
      return "[" + String.join(", ", items) + "]";
    }
    if (value instanceof String) {
      return "'" + value + "'";
    }
    if (value instanceof Boolean) {
      return (Boolean) value ? "True" : "False";
    }
    if (value instanceof Double || value instanceof Float) {
      return Numbers.repr(((Number) value).doubleValue());
    }
    return value == null ? "None" : String.valueOf(value);
  }
}
