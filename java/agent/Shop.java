/*
 * The order system the agent works with: the `shop` tool's five commands, as calls on the other workflows.
 * `agent/shop.py` in Java.
 *
 * The model calls the tool with `order laptop 2400`; an activity hands the words to `Shop.run` here. The three that
 * only look something up run on the agent's own task queue, the two that change something only on the privileged one
 * (`ActivitiesImpl`, `PrivilegedImpl`). An order is started on the order workflow's task queue of this language,
 * `orders-java`, as Python's starts one on `orders`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import blocks.Work;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowExecutionMetadata;
import io.temporal.client.WorkflowNotFoundException;
import io.temporal.client.WorkflowStub;
import io.temporal.client.WorkflowUpdateException;
import io.temporal.failure.TemporalFailure;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import tour.Shared.Order;

/** The order system, reached through a Temporal client. */
public final class Shop {
  /** What {@code shop recent} lists, as a search the Temporal Service answers. */
  public static final String PROCESSES = "WorkflowId STARTS_WITH 'order-' OR WorkflowId STARTS_WITH 'purchase-'";

  /** The pretend warehouse. */
  public static final Map<String, Integer> STOCK;

  /** How long the warehouse takes to answer: long enough to crash something in the middle of it. */
  public static final double STOCK_SECONDS = 4.0;

  /** How many processes {@code shop recent} lists. */
  public static final int MOST_LISTED = 8;

  /** The commands and their arguments, for a mistake's answer. */
  public static final String USAGE =
      "stock <item> | recent | status <id> | order <item> <total> | decide <id> approve|reject";

  /** A number as Python's {@code float()} reads it. */
  private static final Pattern AMOUNT =
      Pattern.compile("[+-]?((\\d(_?\\d)*)?\\.?\\d(_?\\d)*|\\d(_?\\d)*\\.)([eE][+-]?\\d(_?\\d)*)?"
          + "|[+-]?(inf|infinity|nan)", Pattern.CASE_INSENSITIVE);

  static {
    Map<String, Integer> stock = new LinkedHashMap<>();
    stock.put("laptop", 14);
    stock.put("dock", 3);
    stock.put("monitor", 22);
    stock.put("headset", 0);
    stock.put("keyboard", 41);
    stock.put("mouse", 35);
    STOCK = Collections.unmodifiableMap(stock);
  }

  private final WorkflowClient client;

  /**
   * Keep the connection.
   *
   * @param client The connection to Temporal.
   */
  public Shop(WorkflowClient client) {
    this.client = client;
  }

  /** Something the caller can correct; the text goes back to the agent. Python's {@code ShopError}. */
  public static final class ShopError extends RuntimeException {
    private static final long serialVersionUID = 1L;

    ShopError(String message) {
      super(message);
    }
  }

  /**
   * Run one command line, already split into words, and return what it prints.
   *
   * @param words The command and its arguments.
   * @param allowed The commands this caller may run.
   * @return What the command prints: JSON, as Python's {@code json.dumps} writes it.
   * @throws ShopError The command is not one this caller may run, or it was given the wrong arguments.
   */
  public String run(List<String> words, List<String> allowed) {
    String name = words.isEmpty() ? "help" : words.get(0);
    List<String> given = words.isEmpty() ? new ArrayList<String>() : words.subList(1, words.size());
    if (!allowed.contains(name)) {
      throw new ShopError("usage: shop " + USAGE);
    }
    Object said;
    if (name.equals("stock") && given.size() == 1) {
      said = stock(given.get(0));
    } else if (name.equals("recent") && given.isEmpty()) {
      said = recent();
    } else if (name.equals("status") && given.size() == 1) {
      said = status(given.get(0));
    } else if (name.equals("order") && given.size() == 2) {
      said = order(given.get(0), given.get(1));
    } else if (name.equals("decide") && given.size() == 2) {
      said = decide(given.get(0), given.get(1));
    } else {
      throw new ShopError("usage: shop " + USAGE);
    }
    return Text.dumps(said, false);
  }

  /**
   * Look up how many of one item the warehouse has. It is slow to answer.
   *
   * @param item The item's name.
   * @return The item and the number in stock.
   */
  public Map<String, Object> stock(String item) {
    Work.work(STOCK_SECONDS);
    for (Map.Entry<String, Integer> known : STOCK.entrySet()) {
      if (item.toLowerCase(Locale.ROOT).contains(known.getKey())) {
        Map<String, Object> found = new LinkedHashMap<>();
        found.put("item", known.getKey());
        found.put("in_stock", known.getValue());
        return found;
      }
    }
    throw new ShopError(item + " is not an item we sell");
  }

  /**
   * List the newest orders and purchase requests.
   *
   * @return Each one's id, its status and when it started, in this computer's time.
   */
  public List<Map<String, Object>> recent() {
    SimpleDateFormat started = new SimpleDateFormat("MMM dd HH:mm", Locale.ENGLISH);
    List<Map<String, Object>> found = new ArrayList<>();
    try (java.util.stream.Stream<WorkflowExecutionMetadata> listed = client.listExecutions(PROCESSES)) {
      listed.limit(MOST_LISTED).forEach(
          process -> {
            Map<String, Object> one = new LinkedHashMap<>();
            one.put("id", process.getExecution().getWorkflowId());
            one.put("status", status(process.getStatus()));
            one.put("started", started.format(Date.from(process.getStartTime())));
            found.add(one);
          });
    }
    return found;
  }

  /**
   * Look up where one process is.
   *
   * @param processId The process's id.
   * @return Its state, with the decision it waits for, or its result.
   */
  public Map<String, Object> status(String processId) {
    if (!processId.startsWith("order-") && !processId.startsWith("purchase-")) {
      throw new ShopError(processId + " is not an order or a purchase request");
    }
    WorkflowStub handle = client.newUntypedWorkflowStub(processId);
    String status;
    try {
      status = status(handle.describe().getStatus());
    } catch (RuntimeException error) {
      throw notFound(error, "there is no " + processId);
    }
    Map<String, Object> facts = new LinkedHashMap<>();
    facts.put("id", processId);
    facts.put("status", status);
    if (status.equals("completed")) {
      facts.put("result", handle.getResult(Object.class));
    } else if (status.equals("running")) {
      facts.put("now", handle.query(processId.startsWith("order-") ? "status" : "stage", Object.class));
      facts.put("waiting_for_a_decision", handle.query("awaiting", Object.class));
    }
    return facts;
  }

  /**
   * Start an order workflow.
   *
   * @param item The item's name.
   * @param total The price in dollars, as it was typed.
   * @return The order's id and a note about what follows.
   */
  public Map<String, Object> order(String item, String total) {
    String written = Text.strip(total.replace("$", "").replace(",", ""));
    if (!AMOUNT.matcher(written).matches()) {
      throw new ShopError(total + " is not an amount in dollars");
    }
    String lower = written.toLowerCase(Locale.ROOT).replace("_", "");
    double amount =
        lower.endsWith("nan")
            ? Double.NaN
            : lower.endsWith("inf") || lower.endsWith("infinity")
                ? (lower.startsWith("-") ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY)
                : Double.parseDouble(lower);
    Order order = new Order(tour.Shared.nextOrderId(), "agent@example.com", amount);
    order.stepSeconds = 1.5;
    order.approvalTimeoutSeconds = 600;
    tour.Start.startOrder(client, order, tour.Shared.TASK_QUEUE);
    Map<String, Object> placed = new LinkedHashMap<>();
    placed.put("id", order.orderId);
    placed.put("item", item);
    placed.put("amount", amount);
    placed.put("note", amount >= tour.Shared.APPROVAL_THRESHOLD ? "a manager must approve it next" : "on its way");
    return placed;
  }

  /**
   * Answer another process's open decision.
   *
   * @param processId The process that is waiting.
   * @param choice One of the options it offers.
   * @return The process's confirmation.
   */
  public Map<String, Object> decide(String processId, String choice) {
    Object answer;
    try {
      answer = client.newUntypedWorkflowStub(processId).update("decide", Object.class, choice);
    } catch (WorkflowUpdateException refused) {
      Throwable cause = refused.getCause();
      String why =
          cause instanceof TemporalFailure
              ? ((TemporalFailure) cause).getOriginalMessage()
              : String.valueOf(cause == null ? refused.getMessage() : cause.getMessage());
      throw new ShopError(processId + " refused: " + why);
    } catch (RuntimeException error) {
      throw notFound(error, processId + " is not running");
    }
    Map<String, Object> decided = new LinkedHashMap<>();
    decided.put("id", processId);
    decided.put("answer", Text.str(answer));
    return decided;
  }

  /** Name a workflow's status as Python does: {@code running}, {@code completed}, {@code continued_as_new}. */
  private static String status(WorkflowExecutionStatus status) {
    String name = status == null ? "" : status.name();
    String prefix = "WORKFLOW_EXECUTION_STATUS_";
    if (!name.startsWith(prefix) || name.endsWith("UNSPECIFIED") || name.equals("UNRECOGNIZED")) {
      return "unknown";
    }
    return name.substring(prefix.length()).toLowerCase(Locale.ROOT);
  }

  /**
   * Turn "there is no such workflow" into an error the agent can act on.
   *
   * @param error What Temporal answered.
   * @param message What to say when there is no such workflow.
   * @return The error to raise.
   */
  private static RuntimeException notFound(RuntimeException error, String message) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      boolean said =
          cause instanceof StatusRuntimeException
              && ((StatusRuntimeException) cause).getStatus().getCode() == Status.Code.NOT_FOUND;
      if (said || cause instanceof WorkflowNotFoundException) {
        return new ShopError(message);
      }
      if (cause.getCause() == cause) {
        break;
      }
    }
    return error;
  }
}
