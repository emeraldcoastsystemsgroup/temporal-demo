/*
 * The requests a step sends to a model's server.
 *
 * Python's steps send them with the library `httpx`. A step in Java sends the same requests with Java's own
 * `HttpURLConnection`, and reads the same answers.
 *
 * A model may take minutes to answer. While a step waits for the answer it goes on telling Temporal that it is alive:
 * the caller hands in what to do twice a second.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.HttpURLConnection;
import java.net.SocketTimeoutException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/** One request to a model's server, and its answer. */
public final class Http {
  /** How often a step that waits for an answer says that it is alive, in milliseconds: twice a second, as Python. */
  public static final long BEAT_EVERY_MILLIS = 500;

  /** What Python's client says when nobody listens at an address. */
  private static final String NOBODY_THERE = "All connection attempts failed";

  /** The threads that talk to a model's server while the step's own thread waits and says that it is alive. */
  private static final ExecutorService CALLS =
      Executors.newCachedThreadPool(
          work -> {
            Thread thread = new Thread(work, "model call");
            thread.setDaemon(true);
            return thread;
          });

  private Http() {}

  /** An answer: its status, and what came with it. */
  public static final class Response {
    /** The status, such as 200 or 404. */
    public final int status;

    /** The status in words, such as {@code Not Found}. */
    public final String reason;

    /** What was sent back. */
    public final byte[] body;

    /** The address that was asked, for a message about a refusal. */
    public final String url;

    /** The headers that came with it, by their names in small letters, such as {@code retry-after}. */
    public final Map<String, String> headers;

    Response(int status, String reason, byte[] body, String url, Map<String, String> headers) {
      this.status = status;
      this.reason = reason == null ? "" : reason;
      this.body = body;
      this.url = url;
      this.headers = headers;
    }

    /**
     * Read what was sent back as text.
     *
     * @return The text.
     */
    public String text() {
      return new String(body, StandardCharsets.UTF_8);
    }

    /**
     * Say whether the request was refused or failed: any status from 400 on.
     *
     * @return True for an error.
     */
    public boolean isError() {
      return status >= 400;
    }

    /**
     * Raise the error Python's {@code raise_for_status} raises, with the same words, unless the status is a success.
     *
     * @return This answer, when it is a success.
     */
    public Response orRaise() {
      if (status >= 200 && status < 300) {
        return this;
      }
      String kind =
          status < 200
              ? "Informational response"
              : status < 400 ? "Redirect response" : status < 500 ? "Client error" : "Server error";
      throw new StatusError(
          this,
          kind + " '" + status + " " + reason + "' for url '" + url + "'\nFor more information check: "
              + "https://developer.mozilla.org/en-US/docs/Web/HTTP/Status/" + status);
    }
  }

  /**
   * Nobody answered: the other side is not there, went away, or took too long. Python's {@code httpx.TransportError}.
   */
  public static final class TransportError extends RuntimeException {
    private static final long serialVersionUID = 1L;

    /** The name of the error Python's client raises for the same trouble, such as {@code ConnectError}. */
    public final String kind;

    TransportError(String kind, String message) {
      super(message);
      this.kind = kind;
    }
  }

  /** An answer that says no. Python's {@code httpx.HTTPStatusError}. */
  public static final class StatusError extends RuntimeException {
    private static final long serialVersionUID = 1L;

    /** The status of the answer. */
    public final int status;

    /** The answer that said no, with its text and its headers. */
    public final transient Response response;

    StatusError(Response response, String message) {
      super(message);
      this.status = response.status;
      this.response = response;
    }
  }

  /**
   * Send JSON to a server on the network and wait for the whole answer.
   *
   * @param url The address.
   * @param headers What the server wants to see with the request, such as its key.
   * @param body The body, as JSON text.
   * @param seconds How long the connection and each read may take.
   * @param waiting What to do twice a second while the answer is awaited. What it throws ends the wait.
   * @return The answer, whatever its status.
   */
  public static Response post(String url, Map<String, String> headers, String body, double seconds, Runnable waiting) {
    int patience = (int) Math.round(seconds * 1000);
    return call(url, headers, body, patience, patience, null, waiting);
  }

  /**
   * Send JSON to a server on the network and read the answer line by line as it is written.
   *
   * @param url The address.
   * @param headers What the server wants to see with the request.
   * @param body The body, as JSON text.
   * @param connectSeconds How long the connection may take. The answer may take as long as it takes.
   * @param line Gets each line of an answer that is a success, on another thread than the caller's.
   * @param waiting What to do twice a second while the answer is awaited. What it throws ends the wait.
   * @return The answer's status. Its body is empty when the lines were handed over.
   */
  public static Response stream(
      String url, Map<String, String> headers, String body, double connectSeconds, Consumer<String> line,
          Runnable waiting) {
    return call(url, headers, body, (int) Math.round(connectSeconds * 1000), 0, line, waiting);
  }

  private static Response call(
      String url, Map<String, String> headers, String body, int connectMillis, int readMillis, Consumer<String> line,
      Runnable waiting) {
    CompletableFuture<Response> answer = new CompletableFuture<>();
    HttpURLConnection[] open = new HttpURLConnection[1];
    CALLS.execute(
        () -> {
          try {
            HttpURLConnection connection = (HttpURLConnection) new URL(url).openConnection();
            open[0] = connection;
            connection.setConnectTimeout(connectMillis);
            connection.setReadTimeout(readMillis);
            connection.setRequestMethod("POST");
            connection.setDoOutput(true);
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setRequestProperty("Accept", "*/*");
            for (Map.Entry<String, String> header : headers.entrySet()) {
              connection.setRequestProperty(header.getKey(), header.getValue());
            }
            byte[] sent = body.getBytes(StandardCharsets.UTF_8);
            connection.setFixedLengthStreamingMode(sent.length);
            try (OutputStream out = connection.getOutputStream()) {
              out.write(sent);
            }
            int status = connection.getResponseCode();
            boolean success = status >= 200 && status < 300;
            InputStream in = status >= 400 ? connection.getErrorStream() : connection.getInputStream();
            byte[] read = new byte[0];
            if (in != null && success && line != null) {
              try (BufferedReader lines = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                for (String text = lines.readLine(); text != null && !answer.isDone(); text = lines.readLine()) {
                  line.accept(text);
                }
              }
            } else if (in != null) {
              read = all(in);
            }
            Map<String, String> named = new LinkedHashMap<>();
            for (Map.Entry<String, List<String>> header : connection.getHeaderFields().entrySet()) {
              if (header.getKey() != null && !header.getValue().isEmpty()) {
                named.put(header.getKey().toLowerCase(Locale.ROOT), header.getValue().get(0));
              }
            }
            answer.complete(new Response(status, connection.getResponseMessage(), read, url, named));
          } catch (ConnectException refused) {
            answer.completeExceptionally(new TransportError("ConnectError", NOBODY_THERE));
          } catch (SocketTimeoutException slow) {
            answer.completeExceptionally(new TransportError("ReadTimeout", ""));
          } catch (IOException | RuntimeException failed) {
            answer.completeExceptionally(new TransportError("ReadError", String.valueOf(failed.getMessage())));
          }
        });
    try {
      return await(answer, waiting);
    } finally {
      answer.cancel(false);
      if (open[0] != null) {
        open[0].disconnect();
      }
    }
  }

  private static byte[] all(InputStream in) throws IOException {
    try (InputStream from = in) {
      ByteArrayOutputStream read = new ByteArrayOutputStream();
      byte[] piece = new byte[8192];
      for (int count = from.read(piece); count >= 0; count = from.read(piece)) {
        read.write(piece, 0, count);
      }
      return read.toByteArray();
    }
  }

  /** Wait for an answer, doing what the caller wants twice a second. */
  private static Response await(CompletableFuture<Response> answer, Runnable waiting) {
    while (true) {
      try {
        return answer.get(BEAT_EVERY_MILLIS, TimeUnit.MILLISECONDS);
      } catch (TimeoutException notYet) {
        waiting.run();
      } catch (ExecutionException failed) {
        Throwable why = failed.getCause();
        throw why instanceof RuntimeException
            ? (RuntimeException) why
            : new TransportError("ReadError", String.valueOf(why));
      } catch (InterruptedException stopped) {
        Thread.currentThread().interrupt();
        throw new TransportError("ReadError", "the wait was cut off");
      }
    }
  }
}
