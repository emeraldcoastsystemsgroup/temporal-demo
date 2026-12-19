/*
 * The one step that carries out every operation of every product, under the operation's own name: `connect/call.py`
 * in Java.
 *
 * It knows what a retry may do, because the description says how each operation is called:
 *
 * - GET, HEAD, PUT and DELETE are sent again until there is an answer.
 * - POST and PATCH are not, unless the workflow says how to look whether the first attempt did it (`Once`), or that
 *   doing it twice changes nothing.
 * - A refusal (4xx) is final. "Too many requests" is not: the product says when to come back, and that is when the
 *   next attempt is made.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package connect;

import blocks.Kubernetes.Http;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import connect.Describe.Operation;
import connect.Describe.Request;
import connect.Products.Product;
import connect.Shared.Once;
import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInfo;
import io.temporal.activity.DynamicActivity;
import io.temporal.common.converter.EncodedValues;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import javax.net.ssl.SSLException;
import org.slf4j.LoggerFactory;

/** The step a worker runs for every name that is a product's operation, such as {@code gitea.issueCreateComment}. */
public final class Call implements DynamicActivity {
  /**
   * While this file exists, the next answer to a POST is lost after the product did the work. For the demonstration.
   */
  public static final Path LOSE_REPLY = Products.STATE.resolve("lose-reply");

  /** Refusals that a later attempt may not get. */
  static final List<Integer> NOT_FINAL = Collections.unmodifiableList(Arrays.asList(408, 425, 429));

  /** How far back a second attempt looks, in pages. */
  static final int PAGES = 20;

  /** How many things a second attempt reads at a time. */
  static final int PAGE = 50;

  /** The name of the failure when the arguments do not fit the operation. It is final. */
  public static final String WRONG_ARGUMENTS = "WrongArguments";

  /** The name of the failure when no product has such an operation. It is final. */
  public static final String NO_SUCH_OPERATION = "NoSuchOperation";

  /** The name of the failure when an earlier attempt may have done it and nothing says how to look. It is final. */
  public static final String MAY_BE_DONE = "MayBeDone";

  /** The name of the failure when the product gave no answer. The next attempt may get one. */
  public static final String NO_ANSWER = "NoAnswer";

  /** The name of the failure when the product did the work and its answer was lost on purpose. */
  public static final String LOST = "ConnectionError";

  private static final int REFUSAL_LENGTH = 300;
  private static final ObjectMapper JSON = new ObjectMapper();

  /** Make the step, for a worker to register. */
  public Call() {}

  /**
   * Carry out the operation that the step is named after.
   *
   * @param args One {@code Shared.Call}.
   * @return The answer, or the parts of it that the caller wants to keep.
   */
  @Override
  public Object execute(EncodedValues args) {
    ActivityInfo info = Activity.getExecutionContext().getInfo();
    Shared.Call given = args.get(0, Shared.Call.class);
    Shared.Call call = given == null ? new Shared.Call() : given;
    String asked = info.getActivityType();
    int dot = asked.indexOf('.');
    Product product = Products.products().get(dot < 0 ? asked : asked.substring(0, dot));
    Operation operation = product == null ? null : operations(product).get(dot < 0 ? "" : asked.substring(dot + 1));
    if (operation == null) {
      throw ApplicationFailure.newNonRetryableFailure("nothing is called " + asked, NO_SUCH_OPERATION);
    }
    Request request;
    try {
      request = operation.request(call.arguments == null ? new LinkedHashMap<String, Object>() : call.arguments);
    } catch (IllegalArgumentException wrong) {
      throw ApplicationFailure.newNonRetryableFailure(wrong.getMessage(), WRONG_ARGUMENTS);
    }
    List<String> keep = call.keep == null ? Collections.<String>emptyList() : call.keep;
    Http.Answer answer;
    try {
      if (info.getAttempt() > 1 && !(operation.repeatable() || call.repeatable)) {
        Object done = doneBefore(product, operation, call.once);
        if (done != null) {
          LoggerFactory.getLogger(Call.class).info("an earlier attempt did it");
          return kept(done, keep);
        }
      }
      answer = product.send(operation.method, request.path, request.query, call.body);
    } catch (IOException silent) {
      String[] what = named(silent);
      throw ApplicationFailure.newFailure(
          product.name() + " gave no answer: " + (what[0] + " " + what[1]).trim(), NO_ANSWER);
    }
    if (answer.status() >= 400) {
      throw refusal(product, answer);
    }
    if (!operation.repeatable() && Files.exists(LOSE_REPLY)) {
      try {
        Files.delete(LOSE_REPLY);
      } catch (IOException kept) {
        throw ApplicationFailure.newFailure(String.valueOf(kept.getMessage()), "OSError");
      }
      throw ApplicationFailure.newFailure(product.name() + " did it, but its answer was lost", LOST);
    }
    return kept(answer.content().length == 0 ? null : parsed(answer), keep);
  }

  /** Read what a product can do. A description that cannot be had fails this attempt, and the next one asks again. */
  private static Map<String, Operation> operations(Product product) {
    try {
      return product.operations();
    } catch (JsonProcessingException unreadable) {
      throw ApplicationFailure.newFailure(unreadable.getOriginalMessage(), "JSONDecodeError");
    } catch (IOException away) {
      String[] what = named(away);
      throw ApplicationFailure.newFailure(what[1], what[0]);
    } catch (IllegalArgumentException wrong) {
      throw ApplicationFailure.newFailure(wrong.getMessage(), Describe.WRONG);
    }
  }

  /**
   * Look for what an earlier attempt made.
   *
   * @param product The product.
   * @param wanted The operation that is to be done once.
   * @param once What to look for, and where.
   * @return It, or null when there is nothing.
   * @throws IOException The product gave no answer.
   */
  private static Object doneBefore(Product product, Operation wanted, Once once) throws IOException {
    if (once == null) {
      throw ApplicationFailure.newNonRetryableFailure(
          wanted.name + " may have been done by an earlier attempt, and nothing says how to look", MAY_BE_DONE);
    }
    int dot = once.find.indexOf('.');
    String listing = dot < 0 ? "" : once.find.substring(dot + 1);
    Operation operation = operations(product).get(listing);
    if (operation == null) {
      throw ApplicationFailure.newFailure("'" + listing + "'", "KeyError");
    }
    boolean paged = operation.query.contains("page");
    for (int page = 1; page <= PAGES; page++) {
      Map<String, Object> within = new LinkedHashMap<>();
      if (once.within != null) {
        within.putAll(once.within);
      }
      if (paged) {
        within.put("page", page);
        within.put("limit", PAGE);
      }
      Request request;
      try {
        request = operation.request(within);
      } catch (IllegalArgumentException wrong) {
        throw ApplicationFailure.newFailure(wrong.getMessage(), Describe.WRONG);
      }
      Http.Answer answer = product.send(operation.method, request.path, request.query, null);
      if (answer.status() >= 400) {
        throw refusal(product, answer);
      }
      Object said = answer.content().length == 0 ? null : parsed(answer);
      List<?> listed = said instanceof List ? (List<?>) said : Collections.emptyList();
      for (Object entry : listed) {
        Object part = entry instanceof Map ? ((Map<?, ?>) entry).get(once.part) : null;
        if (part != null && String.valueOf(part).contains(once.mark)) {
          return entry;
        }
      }
      if (!paged || listed.size() < PAGE) {
        break;
      }
    }
    return null;
  }

  /**
   * Turn a product's refusal into a failure that says whether and when trying again makes sense.
   *
   * @param product The product.
   * @param answer Its answer.
   * @return The failure: final below 500, except for the three refusals that a later attempt may not get.
   */
  public static ApplicationFailure refusal(Product product, Http.Answer answer) {
    int status = answer.status();
    String text = answer.text();
    int cut = text.offsetByCodePoints(0, Math.min(REFUSAL_LENGTH, text.codePointCount(0, text.length())));
    ApplicationFailure.Builder failure =
        ApplicationFailure.newBuilder()
            .setMessage(product.name() + " answered HTTP " + status + ": " + text.substring(0, cut))
            .setType("Http" + status)
            .setNonRetryable(status < 500 && !NOT_FINAL.contains(status));
    Duration wait = wait(answer.header("Retry-After"));
    // A wait of no time is left out, as Python's SDK leaves it out: then the usual wait applies. Java's SDK would
    // pass it on, and Temporal would try again at once.
    if (wait != null && !wait.isZero()) {
      failure.setNextRetryDelay(wait);
    }
    return failure.build();
  }

  /**
   * Read a {@code Retry-After} header: seconds, or a date.
   *
   * @param written The header's value.
   * @return How long to wait, or null when it says nothing that can be read.
   */
  public static Duration wait(String written) {
    if (written.matches("[0-9]+")) {
      return Duration.ofSeconds(Long.parseLong(written));
    }
    try {
      ZonedDateTime when = ZonedDateTime.parse(written.trim(), DateTimeFormatter.RFC_1123_DATE_TIME);
      Duration until = Duration.between(ZonedDateTime.now(when.getZone()), when);
      return until.isNegative() ? Duration.ZERO : until;
    } catch (DateTimeParseException unreadable) {
      return null;
    }
  }

  /** Cut an answer down to the parts that are worth a place in the history. */
  private static Object kept(Object answer, List<String> keep) {
    if (keep.isEmpty()) {
      return answer;
    }
    if (answer instanceof List) {
      List<Object> entries = new ArrayList<>();
      for (Object entry : (List<?>) answer) {
        entries.add(kept(entry, keep));
      }
      return entries;
    }
    if (answer instanceof Map) {
      Map<?, ?> whole = (Map<?, ?>) answer;
      Map<String, Object> parts = new LinkedHashMap<>();
      for (String name : keep) {
        if (whole.containsKey(name)) {
          parts.put(name, whole.get(name));
        }
      }
      return parts;
    }
    return answer;
  }

  private static Object parsed(Http.Answer answer) {
    try {
      return JSON.readValue(answer.content(), Object.class);
    } catch (IOException unreadable) {
      throw ApplicationFailure.newFailure(String.valueOf(unreadable.getMessage()), "JSONDecodeError");
    }
  }

  /**
   * Name a failure to reach a product as Python's HTTP library names it, so that a history reads the same whichever
   * language made the request.
   *
   * @return The name of the error, and what it says.
   */
  private static String[] named(IOException failure) {
    String said = failure.getMessage() == null ? "" : failure.getMessage();
    if (failure instanceof Products.Refused) {
      return new String[] {"HTTPStatusError", said};
    }
    if (failure instanceof ConnectException) {
      return new String[] {"ConnectError", "All connection attempts failed"};
    }
    if (failure instanceof UnknownHostException) {
      return new String[] {"ConnectError", "[Errno -2] Name or service not known"};
    }
    if (failure instanceof SocketTimeoutException) {
      boolean connecting = said.toLowerCase(Locale.ROOT).contains("connect");
      return new String[] {connecting ? "ConnectTimeout" : "ReadTimeout", ""};
    }
    if (failure instanceof SSLException) {
      return new String[] {"ConnectError", said};
    }
    return new String[] {"ReadError", said};
  }
}
