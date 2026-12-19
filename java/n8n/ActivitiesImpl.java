/*
 * The two activities: run one step of an n8n run, and send a run to n8n again after n8n was gone.
 * `n8n/activities.py` in Java.
 *
 * Both speak to `attach.cjs` inside n8n. It remembers the steps that are running and done, so an attempt that is
 * repeated joins the step or gets its result.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import blocks.Work;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.activity.Activity;
import io.temporal.failure.ApplicationFailure;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UnsupportedEncodingException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import n8n.Shared.Again;
import n8n.Shared.Finished;

/** What a Java worker on the n8n task queue runs for each step. */
public final class ActivitiesImpl implements Activities {
  /** The error type that says: n8n was restarted and does not know this run any more. */
  public static final String UNKNOWN = "UnknownRun";

  /** The error type that says: n8n did not answer, or said that it cannot now. Temporal tries the step again. */
  public static final String DOWN = "N8nDown";

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final TypeReference<LinkedHashMap<String, Object>> FIELDS =
      new TypeReference<LinkedHashMap<String, Object>>() {};

  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  /** What the wrapper answered: the status of its answer, and the answer's text. */
  private static final class Answer {
    final int status;
    final byte[] text;

    Answer(int status, byte[] text) {
      this.status = status;
      this.text = text;
    }
  }

  /**
   * Find the wrapper's address: {@code N8N_ATTACHED}, or n8n's own pod. The run's id is added to each path.
   *
   * @return The address.
   */
  private static String address() {
    String named = System.getenv(Shared.ATTACHED);
    return named == null ? Shared.ATTACHED_IN_THE_POD : named;
  }

  /**
   * One request to n8n. While n8n is down this fails, and Temporal tries again.
   *
   * <p>The request waits for as long as the node takes. It is sent from a thread of its own, so that this one can
   * tell Temporal twice a second that the step is alive.
   *
   * @param path What follows the run's id in the address: nothing, or {@code /steps/} and a number.
   * @param body What to send as JSON, or null to send nothing.
   * @return The fields of the wrapper's answer.
   */
  private static Map<String, Object> ask(String path, Object body) {
    String address = address() + "/runs/" + quoted(Activity.getExecutionContext().getInfo().getWorkflowId()) + path;
    AtomicReference<HttpURLConnection> open = new AtomicReference<>();
    try {
      byte[] sent = body == null ? null : JSON.writeValueAsBytes(body);
      FutureTask<Answer> request = new FutureTask<>(() -> post(address, sent, open));
      Thread sender = new Thread(request, "request to n8n");
      sender.setDaemon(true);
      sender.start();
      Answer answer = heartbeatUntilDone(request, open);
      Map<String, Object> found = JSON.readValue(answer.text, FIELDS);
      if (answer.status >= 400) {
        throw ApplicationFailure.newFailure(String.valueOf(found.get("reason")), DOWN);
      }
      return found;
    } catch (IOException notJson) {
      throw Activity.wrap(notJson);
    }
  }

  /**
   * Wait for the wrapper's answer, and meanwhile tell Temporal that this step is alive. A cancel is heard here: it
   * ends the request.
   *
   * @param request The request, which another thread is sending.
   * @param open The connection the request uses, once it has one.
   * @return The wrapper's answer.
   */
  private static Answer heartbeatUntilDone(FutureTask<Answer> request, AtomicReference<HttpURLConnection> open) {
    try {
      while (true) {
        Work.heartbeat(null);
        try {
          return request.get(Work.HEARTBEAT_EVERY_MILLIS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException stillWaiting) {
          continue;
        }
      }
    } catch (ExecutionException failed) {
      if (failed.getCause() instanceof IOException) {
        throw ApplicationFailure.newFailure("n8n does not answer", DOWN);
      }
      throw Activity.wrap(failed.getCause());
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      throw Activity.wrap(stopped);
    } finally {
      HttpURLConnection connection = open.get();
      if (!request.isDone() && connection != null) {
        connection.disconnect();
      }
    }
  }

  /** Send one POST request, with no limit on how long the answer may take, and read the whole answer. */
  private static Answer post(String address, byte[] sent, AtomicReference<HttpURLConnection> open) throws IOException {
    HttpURLConnection connection = (HttpURLConnection) new URL(address).openConnection();
    open.set(connection);
    connection.setRequestMethod("POST");
    if (sent != null) {
      connection.setDoOutput(true);
      connection.setRequestProperty("Content-Type", "application/json");
      try (OutputStream out = connection.getOutputStream()) {
        out.write(sent);
      }
    }
    int status = connection.getResponseCode();
    ByteArrayOutputStream text = new ByteArrayOutputStream();
    try (InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
      byte[] part = new byte[8192];
      for (int read = in == null ? -1 : in.read(part); read >= 0; read = in.read(part)) {
        text.write(part, 0, read);
      }
    }
    return new Answer(status, text.toByteArray());
  }

  /**
   * Write a run's id for an address as Python's {@code quote(id, safe="")} does, so both languages ask the same one.
   */
  private static String quoted(String id) {
    try {
      return URLEncoder.encode(id, "UTF-8").replace("+", "%20").replace("*", "%2A").replace("%7E", "~");
    } catch (UnsupportedEncodingException impossible) {
      throw new IllegalStateException(impossible);
    }
  }

  @Override
  public Finished runNode(int number) {
    Map<String, Object> answer = ask("/steps/" + number, null);
    String status = String.valueOf(answer.remove("status"));
    if (status.equals("done")) {
      return JSON.convertValue(answer, Finished.class);
    }
    String reason = String.valueOf(answer.get("reason"));
    if (status.equals("failed")) { // a system was not there: Temporal decides when to try again
      throw ApplicationFailure.newFailure(reason, "NodeFailed");
    }
    if (status.equals("unknown")) {
      throw ApplicationFailure.newNonRetryableFailure("n8n was restarted and does not know this run", UNKNOWN);
    }
    throw ApplicationFailure.newNonRetryableFailure(reason, "RunEnded");
  }

  @Override
  public Void runAgain(Again again) {
    ask("", again);
    return null;
  }
}
