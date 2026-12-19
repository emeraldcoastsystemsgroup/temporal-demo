/*
 * How a worker calls another system, and which failures are worth another try: `business/systems.py` in Java.
 *
 * The systems are the microservices in `services/`. They are not written again: a Java step sends the request the
 * Python step sends, with the same idempotency key, and reads the answer the same way.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import blocks.Settings;
import blocks.SocketHttp;
import blocks.Work;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInfo;
import io.temporal.failure.ApplicationFailure;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.HttpURLConnection;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** One call to one system, heartbeating while the system takes its time. */
public final class Systems {
  /** How long a connection may take to open, in milliseconds. */
  public static final int CONNECT_PATIENCE_MILLIS = 2000;

  /**
   * How long one call may wait for the system's answer, in milliseconds. After that nobody knows whether the work was
   * done; the next try finds out.
   */
  public static final int PATIENCE_MILLIS = 5000;

  /** Answers that say "not now". Everything else from 400 up is a decision, and asking again will not change it. */
  public static final Set<Integer> TRY_AGAIN =
      Collections.unmodifiableSet(new HashSet<>(Arrays.asList(408, 425, 429, 500, 502, 503, 504)));

  /** What an address starts with when it is a socket file on this computer. */
  public static final String SOCKET_FILE = "unix:";

  /** The finance system listens on a socket file: only a worker on its own computer can reach it. */
  public static final String LEDGER =
      SOCKET_FILE + Settings.ROOT.resolve("services").resolve("state").resolve("ledger.sock");

  /** The name of the failure when a system does not answer at all. It is tried again. */
  public static final String UNREACHABLE = "Unreachable";

  /** The name of the failure when a system answers "not now". It is tried again. */
  public static final String UNAVAILABLE = "Unavailable";

  /** What Python's HTTP library says when a system takes a request and hangs up without a word. */
  public static final String NO_ANSWER = "Server disconnected without sending a response.";

  /**
   * The setting that stops Java from sending a POST a second time by itself when no answer comes. Java reads it once,
   * before its first HTTP call.
   */
  public static final String NEVER_TWICE = "sun.net.http.retryPost";

  static {
    // Only Temporal decides about another try: a request that Java repeats on its own is one that nobody counts.
    System.setProperty(NEVER_TWICE, "false");
  }

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final TypeReference<LinkedHashMap<String, Object>> ANSWER =
      new TypeReference<LinkedHashMap<String, Object>>() {};

  /** The threads that wait for a system's answer, so that the step's own thread can heartbeat meanwhile. */
  private static final ExecutorService CALLS =
      Executors.newCachedThreadPool(
          work -> {
            Thread thread = new Thread(work, "call to a system");
            thread.setDaemon(true);
            return thread;
          });

  private Systems() {}

  /**
   * Say where a system is: what the variable {@code <SYSTEM>_URL} says, or else its name in the cluster.
   *
   * @param system The system's name, such as {@code inventory}.
   * @return Its base address. One that starts with {@code unix:} is a socket file on this computer.
   */
  public static String location(String system) {
    String named = System.getenv(system.toUpperCase(Locale.ROOT) + "_URL");
    if (named != null) {
      return named;
    }
    return system.equals("ledger") ? LEDGER : "http://" + system;
  }

  /**
   * Make one call to one system and return its answer.
   *
   * <p>{@code key} is the request's idempotency key: a system that has seen it answers again without doing the work
   * again.
   * Left empty, it names this step of this run, which is enough for retries. Payments and documents pass the business
   * reference instead, so that not even a process started twice can charge twice.
   *
   * @param system The system to call.
   * @param method The HTTP method.
   * @param path The path on that system.
   * @param body The JSON body, or null for none.
   * @param key The idempotency key: the same key asks for the same work, which is done once. May be empty.
   * @param secret The API key, for a system that needs one. May be empty.
   * @return The system's answer.
   */
  public static Map<String, Object> call(
      String system, String method, String path, Map<String, Object> body, String key, String secret) {
    ActivityInfo info = Activity.getExecutionContext().getInfo();
    Map<String, String> headers = new LinkedHashMap<>();
    headers.put("Idempotency-Key", key.isEmpty() ? info.getWorkflowRunId() + "/" + info.getActivityId() : key);
    if (!secret.isEmpty()) {
      headers.put("X-Api-Key", secret);
    }
    Reply reply;
    try {
      reply = whileHeartbeating(new Request(system, method, path, headers, body == null ? null : written(body)));
    } catch (IOException error) {
      throw ApplicationFailure.newFailure(system + " cannot be reached: " + problem(error), UNREACHABLE);
    }
    if (TRY_AGAIN.contains(reply.status)) {
      throw ApplicationFailure.newFailure(system + " answered " + reply.status, UNAVAILABLE);
    }
    Map<String, Object> answer = parsed(reply.body);
    if (reply.status >= 400) {
      // The system understood the request and says no: its reason is the failure, and nobody asks again.
      ApplicationFailure refusal =
          ApplicationFailure.newNonRetryableFailure(text(answer, "message"), text(answer, "error"));
      say(system + " says no: " + answer.get("message"));
      throw refusal;
    }
    String repeated = reply.repeated ? " (it had done this already)" : "";
    say(system + " " + path + ": " + Shared.repr(answer) + repeated);
    return answer;
  }

  /**
   * Print one line on the worker's console, with the process and the attempt.
   *
   * @param text What to print.
   */
  public static void say(String text) {
    ActivityInfo info = Activity.getExecutionContext().getInfo();
    String attempt = info.getAttempt() > 1 ? " (attempt " + info.getAttempt() + ")" : "";
    System.out.println(info.getWorkflowId() + "  " + text + attempt);
  }

  /** What a system sent back: the status, whether it said it had done this before, and the body. */
  static final class Reply {
    final int status;
    final boolean repeated;
    final byte[] body;

    Reply(int status, boolean repeated, byte[] body) {
      this.status = status;
      this.repeated = repeated;
      this.body = body;
    }
  }

  /** One request, sent on a thread of its own. */
  private static final class Request implements Callable<Reply> {
    private final String system;
    private final String method;
    private final String path;
    private final Map<String, String> headers;
    private final byte[] body;
    private volatile HttpURLConnection open;

    Request(String system, String method, String path, Map<String, String> headers, byte[] body) {
      this.system = system;
      this.method = method;
      this.path = path;
      this.headers = headers;
      this.body = body;
    }

    @Override
    public Reply call() throws IOException {
      String where = location(system);
      String asked = escaped(path);
      if (where.startsWith(SOCKET_FILE)) {
        return throughTheFile(Paths.get(where.substring(SOCKET_FILE.length())), asked);
      }
      String base = where.endsWith("/") ? where.substring(0, where.length() - 1) : where;
      HttpURLConnection connection = (HttpURLConnection) new URL(base + asked).openConnection();
      open = connection;
      try {
        connection.setConnectTimeout(CONNECT_PATIENCE_MILLIS);
        connection.setReadTimeout(PATIENCE_MILLIS);
        connection.setInstanceFollowRedirects(false);
        connection.setUseCaches(false);
        connection.setRequestMethod(method);
        connection.setRequestProperty("Accept", "*/*");
        // One connection for one call, as in Python: a broken call then never reaches another request.
        connection.setRequestProperty("Connection", "close");
        for (Map.Entry<String, String> header : headers.entrySet()) {
          connection.setRequestProperty(header.getKey(), header.getValue());
        }
        if (body != null) {
          connection.setRequestProperty("Content-Type", "application/json");
          connection.setDoOutput(true);
          try (OutputStream out = connection.getOutputStream()) {
            out.write(body);
          }
        }
        int status = connection.getResponseCode();
        String replay = connection.getHeaderField("Idempotent-Replay");
        boolean repeated = replay != null && !replay.isEmpty();
        try (InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
          return new Reply(status, repeated, in == null ? new byte[0] : everything(in));
        }
      } finally {
        connection.disconnect();
      }
    }

    /**
     * Send the request to a system on a socket file, and say why it could not be reached in Python's words: those of
     * {@code httpx} for a file nobody listens on, for a wait that ran out, and for a system that hung up without a
     * word.
     */
    private Reply throughTheFile(Path file, String asked) throws IOException {
      SocketHttp.Answer answer;
      try {
        String json = body == null ? null : new String(body, StandardCharsets.UTF_8);
        answer = SocketHttp.send(file, system, method, asked, headers, json);
      } catch (ConnectException refused) {
        String said = String.valueOf(refused.getMessage());
        throw new IOException(said.startsWith("no connection to ") ? "ConnectTimeout" : said);
      } catch (SocketTimeoutException late) {
        throw new IOException("ReadTimeout");
      } catch (IOException broken) {
        boolean silent = String.valueOf(broken.getMessage()).contains("closed the connection without an answer");
        throw silent ? new IOException(NO_ANSWER) : broken;
      }
      String replay = answer.header("Idempotent-Replay");
      byte[] said = answer.body().getBytes(StandardCharsets.UTF_8);
      return new Reply(answer.status(), replay != null && !replay.isEmpty(), said);
    }

    /** Give the call up: close its connection, so the thread that waits for the answer stops waiting. */
    void abandon() {
      HttpURLConnection connection = open;
      if (connection != null) {
        connection.disconnect();
      }
    }
  }

  /**
   * Wait for a request's answer while heartbeating twice a second, however slow the system is. A cancel of the step
   * is raised by the heartbeat; the call is then given up.
   */
  private static Reply whileHeartbeating(Request request) throws IOException {
    Future<Reply> answer = CALLS.submit(request);
    try {
      while (true) {
        Work.heartbeat(null);
        try {
          return answer.get(Work.HEARTBEAT_EVERY_MILLIS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException stillWaiting) {
          continue;
        }
      }
    } catch (ExecutionException failed) {
      if (failed.getCause() instanceof IOException) {
        throw (IOException) failed.getCause();
      }
      throw new IllegalStateException(failed.getCause());
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      throw Activity.wrap(stopped);
    } finally {
      if (!answer.isDone()) {
        request.abandon();
        answer.cancel(true);
      }
    }
  }

  /**
   * Write a path the way it goes into a request: a space or a letter outside ASCII becomes {@code %20} and the like.
   */
  private static String escaped(String path) {
    try {
      return new URI(null, null, path, null).toASCIIString();
    } catch (URISyntaxException odd) {
      return path;
    }
  }

  private static byte[] everything(InputStream in) throws IOException {
    ByteArrayOutputStream read = new ByteArrayOutputStream();
    byte[] part = new byte[8192];
    for (int length = in.read(part); length >= 0; length = in.read(part)) {
      read.write(part, 0, length);
    }
    return read.toByteArray();
  }

  private static byte[] written(Map<String, Object> body) {
    try {
      return JSON.writeValueAsBytes(body);
    } catch (JsonProcessingException notJson) {
      throw new IllegalArgumentException(notJson);
    }
  }

  /** Read a system's answer. One that is not a JSON object is a failure of the kind Python has for it. */
  private static Map<String, Object> parsed(byte[] body) {
    try {
      return JSON.readValue(body, ANSWER);
    } catch (JsonProcessingException notAnAnswer) {
      throw ApplicationFailure.newFailure(notAnAnswer.getOriginalMessage(), "JSONDecodeError");
    } catch (IOException unreadable) {
      throw ApplicationFailure.newFailure(String.valueOf(unreadable.getMessage()), "JSONDecodeError");
    }
  }

  /** Read one text of a refusal. A refusal without it is a failure of the kind Python has for a missing key. */
  private static String text(Map<String, Object> answer, String name) {
    if (!answer.containsKey(name)) {
      throw ApplicationFailure.newFailure(Shared.repr(name), "KeyError");
    }
    return String.valueOf(answer.get(name));
  }

  /**
   * Say why a system could not be reached, in the words Python's HTTP library has for the usual reasons, so that a
   * step's failure reads the same whichever language tried.
   */
  private static String problem(IOException error) {
    String said = error.getMessage();
    if (error instanceof SocketTimeoutException) {
      return said != null && said.toLowerCase(Locale.ROOT).contains("connect") ? "ConnectTimeout" : "ReadTimeout";
    }
    if (error instanceof ConnectException) {
      return "All connection attempts failed";
    }
    if (error instanceof UnknownHostException) {
      return "[Errno -2] Name or service not known";
    }
    if ("Unexpected end of file from server".equals(said)) {
      return NO_ANSWER;
    }
    return said == null || said.isEmpty() ? error.getClass().getSimpleName() : said;
  }
}
