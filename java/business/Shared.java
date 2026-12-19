/*
 * What the workflows, the workers and whoever starts them agree on: `business/shared.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import blocks.Numbers;
import blocks.Runner;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The task queues of the three kinds of worker, the plans, and the inputs of the three processes. */
public final class Shared {
  /** The general task queue of the Python workers. A process started there is carried out by Python. */
  public static final String PYTHON_GENERAL = "business";

  /** The task queue of the Python worker that has the payment provider's key. */
  public static final String PYTHON_PAYMENTS = "business-payments";

  /** The task queue of the Python worker beside the finance system. */
  public static final String PYTHON_FINANCE = "business-finance";

  /** The workflows, and calls to systems any worker may use. Its workers run in Kubernetes, as many as are needed. */
  public static final String GENERAL = PYTHON_GENERAL + Runner.LANGUAGE;

  /** Calls to the payment provider. Only this queue's worker has the API key. */
  public static final String PAYMENTS = PYTHON_PAYMENTS + Runner.LANGUAGE;

  /** Calls to the finance system. Its worker runs beside that system, outside the cluster, and takes one at a time. */
  public static final String FINANCE = PYTHON_FINANCE + Runner.LANGUAGE;

  /** What a month of each plan costs, in dollars. */
  public static final Map<String, Double> PLANS = plans();

  private Shared() {}

  private static Map<String, Double> plans() {
    Map<String, Double> plans = new LinkedHashMap<>();
    plans.put("basic", 20.0);
    plans.put("pro", 50.0);
    return Collections.unmodifiableMap(plans);
  }

  /** One item of an order. */
  public static final class Line {
    /** What is ordered. */
    public String item;

    /** How many of it. */
    public int quantity;

    /** What one of it costs, in dollars. */
    public double price;

    /** Make an empty line, for the converter to fill. */
    public Line() {}

    /**
     * Make a line.
     *
     * @param item What is ordered.
     * @param quantity How many of it.
     * @param price What one of it costs, in dollars.
     */
    public Line(String item, int quantity, double price) {
      this.item = item;
      this.quantity = quantity;
      this.price = price;
    }
  }

  /** An order to carry through to the invoice. */
  public static final class SalesOrder {
    /** The business key, also the workflow id. */
    public String orderId;

    /** What is ordered. */
    public List<Line> lines = new ArrayList<>();

    /** Where it goes. */
    public String address = "12 Harbor Street, Springfield";

    /** The customer's card, as a token from the payment provider; never the number itself. */
    public String card = "card-good";

    /** How long the pretend journey takes. */
    public double deliverySeconds = 3;

    /** How long to wait for the carrier's message before asking. */
    public double messageSeconds = 12;

    /** Make an empty order, for the converter to fill. */
    public SalesOrder() {}

    /**
     * Make an order with the usual address, card and waits.
     *
     * @param orderId The business key.
     * @param lines What is ordered.
     */
    public SalesOrder(String orderId, List<Line> lines) {
      this.orderId = orderId;
      this.lines = lines;
    }

    /**
     * Add up the price of all lines, to the cent, as Python's {@code round(sum(...), 2)} does.
     *
     * @return The order's total in dollars.
     */
    public double total() {
      double[] prices = new double[lines.size()];
      for (int at = 0; at < prices.length; at++) {
        prices[at] = lines.get(at).quantity * lines.get(at).price;
      }
      // The sum's exact value decides which cent is nearest, and a sum exactly between two goes to the even one.
      return new BigDecimal(Numbers.total(prices)).setScale(2, RoundingMode.HALF_EVEN).doubleValue();
    }
  }

  /** Somebody who wants to become a customer. */
  public static final class Application {
    /** The new customer's id, also the workflow id. */
    public String customerId;

    /** The applicant's name. */
    public String name;

    /** Whether their papers came with the application. */
    public boolean documents = true;

    /** How long to wait for the papers before reminding the applicant. */
    public double reminderSeconds = 8;

    /** How many reminders are sent before the application ends. */
    public int reminders = 3;

    /** How long a person has to review an unclear identity. */
    public double reviewSeconds = 300;

    /** Make an empty application, for the converter to fill. */
    public Application() {}

    /**
     * Make an application with papers and the usual waits.
     *
     * @param customerId The new customer's id.
     * @param name The applicant's name.
     */
    public Application(String customerId, String name) {
      this.customerId = customerId;
      this.name = name;
    }
  }

  /**
   * A plan billed every month. {@code months} and {@code collected} carry on when a long history starts afresh.
   *
   * <p>{@code monthSeconds} is how long a pretend month lasts, and {@code graceSeconds} how long a customer has to
   * replace a
   * declined card before the next try.
   */
  public static final class Subscription {
    /** The business key, also the workflow id. */
    public String subscriptionId;

    /** The customer's name. */
    public String name;

    /** The plan that is billed: one of {@code PLANS}. */
    public String plan = "basic";

    /** The card that is charged. */
    public String card = "card-good";

    /** How long a pretend month lasts. */
    public double monthSeconds = 6;

    /** How long the customer has to replace a declined card before the next try. */
    public double graceSeconds = 10;

    /** How many times a month's charge is tried. */
    public int tries = 3;

    /** How many months have begun. */
    public int months = 0;

    /** The money that has come in, in dollars. */
    public double collected = 0;

    /** Make an empty subscription, for the converter to fill. */
    public Subscription() {}

    /**
     * Make a subscription to the basic plan with the usual card and waits.
     *
     * @param subscriptionId The business key.
     * @param name The customer's name.
     */
    public Subscription(String subscriptionId, String name) {
      this.subscriptionId = subscriptionId;
      this.name = name;
    }
  }

  /**
   * Write a value as Python's {@code repr} does, so that a console line or a refusal that shows one reads the same in
   * both
   * languages: {@code 'gold'}, {@code {'charge': 'ch-7', 'amount': 2400.0}}, {@code True}, {@code None}.
   *
   * @param value A text, a number, a truth value, nothing, or a list or a map of these: what JSON can hold.
   * @return The text Python writes for it.
   */
  public static String repr(Object value) {
    if (value == null) {
      return "None";
    }
    if (value instanceof Boolean) {
      return (Boolean) value ? "True" : "False";
    }
    if (value instanceof Double || value instanceof Float) {
      return Numbers.repr(((Number) value).doubleValue());
    }
    if (value instanceof Number) {
      return value.toString();
    }
    if (value instanceof Map) {
      List<String> entries = new ArrayList<>();
      for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
        entries.add(repr(entry.getKey()) + ": " + repr(entry.getValue()));
      }
      return "{" + String.join(", ", entries) + "}";
    }
    if (value instanceof Iterable) {
      List<String> entries = new ArrayList<>();
      for (Object entry : (Iterable<?>) value) {
        entries.add(repr(entry));
      }
      return "[" + String.join(", ", entries) + "]";
    }
    return quoted(value.toString());
  }

  /** Write a text in quotes as Python does: single ones, unless the text has a single quote and no double one. */
  private static String quoted(String text) {
    char quote = text.indexOf('\'') >= 0 && text.indexOf('"') < 0 ? '"' : '\'';
    StringBuilder written = new StringBuilder().append(quote);
    for (int at = 0; at < text.length(); ) {
      int point = text.codePointAt(at);
      at += Character.charCount(point);
      if (point == quote || point == '\\') {
        written.append('\\').appendCodePoint(point);
      } else if (point == '\n') {
        written.append("\\n");
      } else if (point == '\r') {
        written.append("\\r");
      } else if (point == '\t') {
        written.append("\\t");
      } else if (printable(point)) {
        written.appendCodePoint(point);
      } else {
        written.append(String.format(point < 0x100 ? "\\x%02x" : point < 0x10000 ? "\\u%04x" : "\\U%08x", point));
      }
    }
    return written.append(quote).toString();
  }

  /** Say whether Python writes a character as it is: everything but controls, separators and unassigned ones. */
  private static boolean printable(int point) {
    switch (Character.getType(point)) {
      case Character.CONTROL:
      case Character.FORMAT:
      case Character.SURROGATE:
      case Character.PRIVATE_USE:
      case Character.UNASSIGNED:
      case Character.LINE_SEPARATOR:
      case Character.PARAGRAPH_SEPARATOR:
        return false;
      case Character.SPACE_SEPARATOR:
        return point == ' ';
      default:
        return true;
    }
  }
}
