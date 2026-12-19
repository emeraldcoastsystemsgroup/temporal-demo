/*
 * The steps of the busy queues: the activities of `busy/workflow.py` in Java.
 *
 * A job only takes time. A price is asked of the partner's service, the same one the Python step asks, with the same
 * request: `POST /quotes` with the reference as JSON, over the service's socket file.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package busy;

import blocks.Policy;
import blocks.SocketHttp;
import busy.Shared.Job;
import busy.Shared.Quote;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.activity.Activity;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.util.Collections;

/** What a Java worker on a busy queue runs for each step. */
public final class ActivitiesImpl {
  /** The status with which the partner refuses a request it has no time for. */
  public static final int TOO_MANY_REQUESTS = 429;

  /** The name of the failure when the partner refuses. It is the type Python gives the same failure. */
  public static final String TOO_MANY = "TooMany";

  private static final ObjectMapper JSON = new ObjectMapper();

  private ActivitiesImpl() {}

  /** What a worker for jobs runs. */
  public static final class Jobs implements Activities.Jobs {
    /** Make the steps, for a worker to register. */
    public Jobs() {}

    @Override
    public String doJob(Job job) {
      try {
        Thread.sleep(Math.round(Shared.JOB_SECONDS * 1000));
      } catch (InterruptedException stopped) {
        Thread.currentThread().interrupt();
        throw Activity.wrap(stopped);
      }
      return job.customer + " " + job.number;
    }
  }

  /** What a worker for prices runs. */
  public static final class Quotes implements Activities.Quotes {
    /** Make the steps, for a worker to register. */
    public Quotes() {}

    /**
     * {@inheritDoc}
     *
     * <p>A refusal carries {@code Retry-After}. The step passes it on as the time of its next attempt, so the retry
     * comes
     * when the partner said, whatever the retry rule of the workflow says.
     */
    @Override
    public double askPartner(Quote quote) {
      SocketHttp.Answer answer;
      try {
        String reference = quote.batch + "-" + quote.number;
        String wanted = JSON.writeValueAsString(Collections.singletonMap("reference", reference));
        answer = SocketHttp.post(Shared.partner(), "partner", "/quotes", wanted);
      } catch (ConnectException nobody) {
        throw ApplicationFailure.newFailure(nobody.getMessage(), "ConnectError"); // the names `httpx` has for these
      } catch (SocketTimeoutException late) {
        throw ApplicationFailure.newFailure(late.getMessage(), "ReadTimeout");
      } catch (IOException failed) {
        throw Activity.wrap(failed);
      }
      if (answer.status() == TOO_MANY_REQUESTS) {
        throw ApplicationFailure.newBuilder()
            .setMessage("the partner has too many requests")
            .setType(TOO_MANY)
            .setNextRetryDelay(Policy.seconds(Double.parseDouble(answer.header("Retry-After"))))
            .build();
      }
      if (answer.status() < 200 || answer.status() >= 300) {
        // What `raise_for_status()` of Python's `httpx` says, so the failure reads the same in both languages.
        throw ApplicationFailure.newFailure(
            kind(answer.status()) + " '" + answer.status() + " " + answer.reason()
                + "' for url 'http://partner/quotes'\nFor more information check: "
                + "https://developer.mozilla.org/en-US/docs/Web/HTTP/Status/" + answer.status(),
            "HTTPStatusError");
      }
      try {
        JsonNode price = JSON.readTree(answer.body()).get("price");
        if (price == null) {
          throw ApplicationFailure.newFailure("'price'", "KeyError"); // what Python raises for a missing name
        }
        return price.asDouble();
      } catch (IOException unreadable) {
        throw Activity.wrap(unreadable);
      }
    }

    private static String kind(int status) {
      if (status >= 500) {
        return "Server error";
      }
      return status >= 400 ? "Client error" : status >= 300 ? "Redirect response" : "Informational response";
    }
  }
}
