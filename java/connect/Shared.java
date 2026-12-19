/*
 * What a workflow uses to call a product: `connect/shared.py` in Java.
 *
 *     Shared.use("gitea.issueCreateComment", "Answer the ticket", new Shared.Call(here).body(comment).keep("id"));
 *
 * Every operation of a product is a step under its own name. One step of the worker carries out all of them
 * (`Call.java`), so nothing is written for a product here.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package connect;

import blocks.Policy;
import io.temporal.activity.ActivityOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The values that say what a product is asked to do, and the call a workflow makes with them. */
public final class Shared {
  /** How long one attempt to reach a product may take. */
  public static final Duration ATTEMPT = Duration.ofSeconds(30);

  /**
   * The variable of the environment that names another file of products than {@code python/connect/products.toml}. A
   * test names one that leads to its own ticket system, as the Python tests replace {@code call.products}.
   */
  public static final String PRODUCTS_VARIABLE = "CONNECT_PRODUCTS";

  /**
   * The feature whose folder of kept files both languages share: the copies of the products' descriptions, and the
   * file that loses one answer. {@code CONNECT_STATE} names another folder, as the Python tests replace {@code
   * products.STATE} and {@code call.LOSE_REPLY}.
   */
  public static final String FEATURE = "connect";

  private Shared() {}

  /** How to find out whether an earlier attempt already did it. Few products offer an idempotency key. */
  public static final class Once {
    /** A text that only this call puts into what it makes. */
    public String mark;

    /** The operation that lists such things. */
    public String find;

    /** The arguments of that operation. */
    public Map<String, Object> within = new LinkedHashMap<>();

    /** Where in each of them the mark stands. */
    public String part = "body";

    /** Make an empty one, for the converter to fill. */
    public Once() {}

    /**
     * Say how to look for what a call makes.
     *
     * @param mark A text that only this call puts into what it makes.
     * @param find The operation that lists such things.
     * @param within The arguments of that operation.
     */
    public Once(String mark, String find, Map<String, Object> within) {
      this.mark = mark;
      this.find = find;
      this.within = within;
    }
  }

  /** What one step is asked to do. The operation is the step's name. */
  public static final class Call {
    /** The values for the operation's path and query. */
    public Map<String, Object> arguments = new LinkedHashMap<>();

    /** What to send. Null sends nothing. */
    public Object body;

    /** The parts of the answer to record in the history. Empty: all of them. */
    public List<String> keep = new ArrayList<>();

    /** How a second attempt finds out that the first one did it. Null: nothing says how. */
    public Once once;

    /** The caller knows that doing it twice changes nothing more, such as closing a ticket. */
    public boolean repeatable;

    /** Make a call without arguments. */
    public Call() {}

    /**
     * Make a call.
     *
     * @param arguments The values for the operation's path and query.
     */
    public Call(Map<String, Object> arguments) {
      this.arguments = arguments;
    }

    /**
     * Say what to send.
     *
     * @param sent The body, as it will be written in JSON.
     * @return This call.
     */
    public Call body(Object sent) {
      this.body = sent;
      return this;
    }

    /**
     * Say which parts of the answer are worth a place in the history.
     *
     * @param parts Their names.
     * @return This call.
     */
    public Call keep(String... parts) {
      this.keep = new ArrayList<>(Arrays.asList(parts));
      return this;
    }

    /**
     * Say how a second attempt finds out that the first one did it.
     *
     * @param how What to look for, and where.
     * @return This call.
     */
    public Call once(Once how) {
      this.once = how;
      return this;
    }

    /**
     * Say that doing it twice changes nothing more.
     *
     * @return This call.
     */
    public Call repeatable() {
      this.repeatable = true;
      return this;
    }
  }

  /**
   * Carry out one operation of a product as a step of the workflow.
   *
   * <p>The step is asked for on the run's own task queue, or on the one its memo names ({@code Policy.stepsQueue}).
   *
   * @param operation The product and its operation, such as {@code gitea.issueCreateComment}.
   * @param summary The step's label in the Web UI.
   * @param call The arguments, what to send, what to keep of the answer, and what a second attempt may do.
   * @return The answer as it is in JSON: a map, a list, a text, a number, or null when the product sent nothing.
   */
  public static Object use(String operation, String summary, Call call) {
    ActivityOptions.Builder options =
        ActivityOptions.newBuilder()
            .setStartToCloseTimeout(ATTEMPT)
            .setRetryOptions(Policy.STEP_RETRY)
            .setSummary(summary);
    String elsewhere = Policy.stepsQueue();
    if (elsewhere != null) {
      options.setTaskQueue(elsewhere);
    }
    return Workflow.newUntypedActivityStub(options.build()).execute(operation, Object.class, call);
  }
}
