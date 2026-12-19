/*
 * The activities of a release and an incident: each one thing done to, or asked about, the shop's checkout.
 * `live/steps.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import blocks.Kubernetes.Http;
import blocks.Work;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInfo;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import live.Shared.Evidence;
import live.Shared.Release;
import live.Shared.Review;

/** What a Java worker of the Live code page, or of the tickets, runs for each step. */
public final class StepsImpl implements Steps {
  /** A step takes at least this long, so that people can follow it and press a button in the middle of it. */
  public static final double LEAST_SECONDS = leastSeconds();

  /** What the tests run with. TAX_RATE is here, and not in production: the oldest story there is. */
  public static final Map<String, String> TEST_SETTINGS = testSettings();

  /** How many test orders decide whether the checkout works. */
  public static final int TEST_ORDERS = 10;

  /** The name of the failure of a release whose tests fail. It is not tried again. */
  public static final String TEST_FAILED = "TestFailed";

  /** The name of the failure when a fix is asked for that does not exist. It is not tried again. */
  public static final String NO_SUCH_FIX = "NoSuchFix";

  private static final ObjectMapper JSON = new ObjectMapper();

  /** Make the steps, for a worker to register. */
  public StepsImpl() {}

  private static double leastSeconds() {
    String named = System.getenv(Shared.LEAST_SECONDS_VARIABLE);
    return named == null || named.isEmpty() ? 2.5 : Double.parseDouble(named);
  }

  private static Map<String, String> testSettings() {
    String named = System.getenv(Shared.TEST_SETTINGS_VARIABLE);
    Map<String, String> settings = new LinkedHashMap<>();
    for (String one : (named == null || named.isEmpty() ? "CURRENCY=USD,TAX_RATE=0.07" : named).split(",")) {
      int equals = one.indexOf('=');
      if (equals > 0) {
        settings.put(one.substring(0, equals).trim(), one.substring(equals + 1).trim());
      }
    }
    return Collections.unmodifiableMap(settings);
  }

  /**
   * Do a step's work while heartbeating, and stretch it to {@code LEAST_SECONDS} when it was quicker.
   *
   * <p>The work is a call to another system that may be slow, so it runs on a thread of its own, and this one, the
   * step's, tells the service twice a second that the step is alive. A cancel is heard here, and stops the work.
   */
  private static <T> T unhurried(Supplier<T> work) {
    long began = System.nanoTime();
    FutureTask<T> task = new FutureTask<>(work::get);
    Thread thread = new Thread(task, "the work of " + Activity.getExecutionContext().getInfo().getActivityType());
    thread.setDaemon(true);
    thread.start();
    T done;
    try {
      while (true) {
        Work.heartbeat(null);
        try {
          done = task.get(Work.HEARTBEAT_EVERY_MILLIS, TimeUnit.MILLISECONDS);
          break;
        } catch (TimeoutException stillWorking) {
          continue;
        }
      }
    } catch (ExecutionException failed) {
      Throwable cause = failed.getCause();
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      throw cause instanceof RuntimeException ? (RuntimeException) cause : new IllegalStateException(cause);
    } catch (InterruptedException stopped) {
      task.cancel(true);
      Thread.currentThread().interrupt();
      throw Activity.wrap(stopped);
    } catch (RuntimeException cancelled) {
      task.cancel(true);
      throw cancelled;
    }
    Work.work(Math.max(0.0, LEAST_SECONDS - (System.nanoTime() - began) / 1e9));
    return done;
  }

  // ---------------------------------------------------------------------------------------------- a release

  @Override
  public String runTests(String version) {
    return unhurried(
        () -> {
          Map<String, String> settings = new LinkedHashMap<>(TEST_SETTINGS);
          settings.put("RELEASE", version);
          try (Checkout service = new Checkout(settings)) {
            String runs = read(service.ask("GET", "/healthz", null)).path("release").asText();
            if (!runs.equals(version)) {
              throw failedTest("it runs another version");
            }
            Http.Answer answer = service.ask("POST", "/checkout", "{\"prices\":[10.0,5.0]}");
            if (answer.status() != 200 || !(read(answer).path("total").asDouble(Double.NaN) >= 15.0)) {
              throw failedTest(answer.text());
            }
          } catch (Checkout.Refused refused) {
            throw failedTest(refused.getMessage());
          }
          return "2 tests passed";
        });
  }

  private static ApplicationFailure failedTest(String why) {
    return ApplicationFailure.newNonRetryableFailure("a test failed: " + why, TEST_FAILED);
  }

  private static JsonNode read(Http.Answer answer) {
    try {
      return JSON.readTree(answer.content());
    } catch (IOException unreadable) {
      throw failedTest(String.valueOf(unreadable.getMessage()));
    }
  }

  @Override
  public Review reviewRelease(String version) {
    return unhurried(
        () -> {
          String code = Checkout.change(version);
          String change = Advice.asChange(version, code, new Shop().settings());
          Map<String, Object> said = Advice.ask(Advice.REVIEW_PROMPT, change, Advice.REVIEW_SHAPE);
          return new Review(String.valueOf(said.get("risk")), String.valueOf(said.get("advice")));
        });
  }

  @Override
  public String deploy(String version) {
    return unhurried(
        () -> {
          new Shop().release(version, "the pipeline");
          return version + " runs";
        });
  }

  @Override
  public String rollBack(String version) {
    return unhurried(() -> new Shop().rollBack(version));
  }

  // ---------------------------------------------------------------------------------------------- an incident

  @Override
  public List<String> readLog() {
    return unhurried(
        () -> {
          Shop shop = new Shop();
          shop.failures(3);
          return shop.log();
        });
  }

  @Override
  public List<Release> listReleases() {
    return unhurried(() -> new Shop().releases());
  }

  @Override
  public Shared.Advice askModel(Evidence evidence) {
    return unhurried(
        () -> {
          String text = Advice.asText(evidence, System.currentTimeMillis() / 1000.0);
          Map<String, Object> said = Advice.ask(Advice.INCIDENT_PROMPT, text, Advice.ADVICE_SHAPE);
          return new Shared.Advice(
              String.valueOf(said.get("cause")), String.valueOf(said.get("quote")), String.valueOf(said.get("fix")));
        });
  }

  @Override
  public String applyFix(String fix, String version) {
    ActivityInfo info = Activity.getExecutionContext().getInfo();
    String done =
        unhurried(
            () -> {
              Shop shop = new Shop();
              if (Advice.ROLL_BACK.equals(fix)) {
                return "rolled back to " + shop.rollBack(version);
              }
              if (Advice.RESTART.equals(fix)) {
                // Tried again, it is the same restart.
                shop.restart(info.getWorkflowRunId() + "/" + info.getActivityId());
                return "restarted";
              }
              return null;
            });
    if (done == null) {
      throw ApplicationFailure.newNonRetryableFailure("there is no fix " + quoted(fix), NO_SUCH_FIX);
    }
    return done;
  }

  /** Write a text in quotes as Python's {@code repr} does, for a failure's message. */
  private static String quoted(String text) {
    if (text == null) {
      return "None";
    }
    char quote = text.contains("'") && !text.contains("\"") ? '"' : '\'';
    String inside = text.replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");
    return quote + (quote == '\'' ? inside.replace("'", "\\'") : inside) + quote;
  }

  // ---------------------------------------------------------------------------------------------- both

  @Override
  public Boolean checkoutWorks() {
    return unhurried(() -> new Shop().failures(TEST_ORDERS) == 0);
  }
}
