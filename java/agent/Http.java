/*
 * The requests a step sends: to a harness through its socket file, and to a model's server over the network.
 *
 * Python's steps send them with the library `httpx`. A step in Java sends the same requests and reads the same
 * answers. A model's server is reached with Java's own `HttpURLConnection`. Java 8 cannot open a socket file, so the
 * harness is reached with the network library that comes with the Temporal SDK (Netty, inside gRPC), which can on
 * Linux. The harness and its sandbox run on Linux only.
 *
 * A request may take as long as the agent works. While a step waits for the answer it goes on telling Temporal that
 * it is alive: the caller hands in what to do twice a second.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import io.grpc.netty.shaded.io.netty.bootstrap.Bootstrap;
import io.grpc.netty.shaded.io.netty.buffer.ByteBufUtil;
import io.grpc.netty.shaded.io.netty.buffer.Unpooled;
import io.grpc.netty.shaded.io.netty.channel.Channel;
import io.grpc.netty.shaded.io.netty.channel.ChannelFuture;
import io.grpc.netty.shaded.io.netty.channel.ChannelHandlerContext;
import io.grpc.netty.shaded.io.netty.channel.ChannelInitializer;
import io.grpc.netty.shaded.io.netty.channel.ChannelOption;
import io.grpc.netty.shaded.io.netty.channel.EventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.MultiThreadIoEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.SimpleChannelInboundHandler;
import io.grpc.netty.shaded.io.netty.channel.epoll.Epoll;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollDomainSocketChannel;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollIoHandler;
import io.grpc.netty.shaded.io.netty.channel.unix.DomainSocketAddress;
import io.grpc.netty.shaded.io.netty.handler.codec.http.DefaultFullHttpRequest;
import io.grpc.netty.shaded.io.netty.handler.codec.http.FullHttpRequest;
import io.grpc.netty.shaded.io.netty.handler.codec.http.FullHttpResponse;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpClientCodec;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpHeaderNames;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpMethod;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpObjectAggregator;
import io.grpc.netty.shaded.io.netty.handler.codec.http.HttpVersion;
import io.grpc.netty.shaded.io.netty.util.concurrent.DefaultThreadFactory;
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
import java.nio.file.Path;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/** One request and its answer, over a socket file or over the network. */
public final class Http {
  /** How often a step that waits for an answer says that it is alive, in milliseconds: twice a second, as Python. */
  public static final long BEAT_EVERY_MILLIS = 500;

  /** How long a connection may take to open, in seconds. Python's client for the harness allows the same. */
  private static final int CONNECT_SECONDS = 30;

  /** The largest answer of a harness that is read. A report holds a whole context, which is megabytes at most. */
  private static final int LARGEST_ANSWER = 512 * 1024 * 1024;

  /** What Python's client says when nobody listens at an address. */
  private static final String NOBODY_THERE = "All connection attempts failed";

  /** What Python's client says when the other side went away before it answered. */
  private static final String WENT_AWAY = "Server disconnected without sending a response.";

  /** The threads that read from socket files. They do not keep the program alive. */
  private static EventLoopGroup sockets;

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

    Response(int status, String reason, byte[] body, String url) {
      this.status = status;
      this.reason = reason == null ? "" : reason;
      this.body = body;
      this.url = url;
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
          status,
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

    StatusError(int status, String message) {
      super(message);
      this.status = status;
    }
  }

  /**
   * Send one request through a socket file and wait for the whole answer.
   *
   * @param socket The socket file.
   * @param method {@code GET} or {@code POST}.
   * @param path The path with its query, such as {@code /api/session/ses_inside_1/message?limit=200}.
   * @param body The body as JSON text, or null for none.
   * @param login A name and a password with a colon between them, or null when none is asked for.
   * @param waiting What to do twice a second while the answer is awaited. What it throws ends the wait.
   * @return The answer, whatever its status.
   */
  public static Response throughSocket(Path socket, String method, String path, String body, String login,
      Runnable waiting) {
    CompletableFuture<Response> answer = new CompletableFuture<>();
    byte[] sent = body == null ? new byte[0] : body.getBytes(StandardCharsets.UTF_8);
    FullHttpRequest request =
        new DefaultFullHttpRequest(
            HttpVersion.HTTP_1_1, HttpMethod.valueOf(method), path, Unpooled.wrappedBuffer(sent));
    request.headers().set(HttpHeaderNames.HOST, "harness");
    request.headers().set(HttpHeaderNames.ACCEPT, "*/*");
    request.headers().set(HttpHeaderNames.CONNECTION, "close");
    if (body != null) {
      request.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
      request.headers().set(HttpHeaderNames.CONTENT_LENGTH, sent.length);
    }
    if (login != null) {
      String encoded = Base64.getEncoder().encodeToString(login.getBytes(StandardCharsets.UTF_8));
      request.headers().set(HttpHeaderNames.AUTHORIZATION, "Basic " + encoded);
    }
    String url = "http://harness" + path;
    Bootstrap connection =
        new Bootstrap()
            .group(socketThreads())
            .channel(EpollDomainSocketChannel.class)
            .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, CONNECT_SECONDS * 1000)
            .handler(
                new ChannelInitializer<Channel>() {
                  @Override
                  protected void initChannel(Channel channel) {
                    channel.pipeline().addLast(new HttpClientCodec());
                    channel.pipeline().addLast(new HttpObjectAggregator(LARGEST_ANSWER));
                    channel.pipeline().addLast(new TakesTheAnswer(answer, url));
                  }
                });
    ChannelFuture connecting = connection.connect(new DomainSocketAddress(socket.toFile()));
    connecting.addListener(
        done -> {
          if (connecting.isSuccess()) {
            connecting.channel().writeAndFlush(request);
          } else {
            request.release();
            // The socket file is not there, or nobody listens on it: the harness is starting, or it died.
            answer.completeExceptionally(new TransportError("ConnectError", NOBODY_THERE));
          }
        });
    try {
      return await(answer, waiting);
    } finally {
      connecting.channel().close();
    }
  }

  /** Completes the answer of one request, or says why there is none. */
  private static final class TakesTheAnswer extends SimpleChannelInboundHandler<FullHttpResponse> {
    private final CompletableFuture<Response> answer;
    private final String url;

    TakesTheAnswer(CompletableFuture<Response> answer, String url) {
      this.answer = answer;
      this.url = url;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext context, FullHttpResponse response) {
      byte[] body = ByteBufUtil.getBytes(response.content());
      answer.complete(new Response(response.status().code(), response.status().reasonPhrase(), body, url));
      context.close();
    }

    @Override
    public void channelInactive(ChannelHandlerContext context) {
      answer.completeExceptionally(new TransportError("RemoteProtocolError", WENT_AWAY));
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext context, Throwable error) {
      answer.completeExceptionally(new TransportError("ReadError", String.valueOf(error.getMessage())));
      context.close();
    }
  }

  private static synchronized EventLoopGroup socketThreads() {
    if (sockets == null) {
      if (!Epoll.isAvailable()) {
        Throwable why = Epoll.unavailabilityCause();
        throw new TransportError("ConnectError", "Java cannot open a socket file on this computer: " + why);
      }
      sockets = new MultiThreadIoEventLoopGroup(2, new DefaultThreadFactory("harness socket", true),
          EpollIoHandler.newFactory());
    }
    return sockets;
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
            answer.complete(new Response(status, connection.getResponseMessage(), read, url));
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
