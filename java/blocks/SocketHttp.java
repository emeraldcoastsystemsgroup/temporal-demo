/*
 * One HTTP request to a service that listens on a socket file, as the partner's service and the finance system do.
 * Python's steps reach such a service with `httpx.AsyncHTTPTransport(uds=...)`.
 *
 * Java 8 cannot open a socket file by itself, and `HttpURLConnection` cannot be given one. The gRPC library that the
 * Temporal SDK brings can, on Linux, which is where the demonstrations run: this uses its network code (Netty, under
 * the names gRPC gives it) for the connection, and writes and reads the HTTP itself. A request asks the service to
 * close the connection after its answer, so the answer is everything that comes until then.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import io.grpc.netty.shaded.io.netty.bootstrap.Bootstrap;
import io.grpc.netty.shaded.io.netty.buffer.ByteBuf;
import io.grpc.netty.shaded.io.netty.buffer.Unpooled;
import io.grpc.netty.shaded.io.netty.channel.Channel;
import io.grpc.netty.shaded.io.netty.channel.ChannelFuture;
import io.grpc.netty.shaded.io.netty.channel.ChannelHandlerContext;
import io.grpc.netty.shaded.io.netty.channel.ChannelInboundHandlerAdapter;
import io.grpc.netty.shaded.io.netty.channel.EventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.MultiThreadIoEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.epoll.Epoll;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollDomainSocketChannel;
import io.grpc.netty.shaded.io.netty.channel.epoll.EpollIoHandler;
import io.grpc.netty.shaded.io.netty.channel.unix.DomainSocketAddress;
import io.grpc.netty.shaded.io.netty.util.concurrent.DefaultThreadFactory;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** A small HTTP client for a socket file. */
public final class SocketHttp {
  /** How long to wait for the connection, and then for the answer, in seconds. It is the wait {@code httpx} has. */
  public static final int PATIENCE_SECONDS = 5;

  private SocketHttp() {}

  /** What a service answered. */
  public static final class Answer {
    private final int status;
    private final String reason;
    private final Map<String, String> headers;
    private final String body;

    private Answer(int status, String reason, Map<String, String> headers, String body) {
      this.status = status;
      this.reason = reason;
      this.headers = headers;
      this.body = body;
    }

    /**
     * Return the answer's status.
     *
     * @return The number, for example 200 or 429.
     */
    public int status() {
      return status;
    }

    /**
     * Return the words that came with the status.
     *
     * @return The words, for example {@code Too Many Requests}.
     */
    public String reason() {
      return reason;
    }

    /**
     * Read one of the answer's headers.
     *
     * @param name The header's name, in small or capital letters.
     * @return Its value, or null when the answer has no such header.
     */
    public String header(String name) {
      return headers.get(name);
    }

    /**
     * Return what the service sent after the headers.
     *
     * @return The text, which is JSON for the demo's services.
     */
    public String body() {
      return body;
    }
  }

  /**
   * Send JSON to a service with POST and wait for its answer.
   *
   * @param socket The socket file the service listens on.
   * @param host The name the request gives the service, for example {@code partner}.
   * @param path Where to post, for example {@code /quotes}.
   * @param json What to send.
   * @return The service's answer, whatever its status.
   * @throws ConnectException Nobody listens on the socket file.
   * @throws SocketTimeoutException The service did not answer in time.
   * @throws IOException The request could not be sent, or the answer is not HTTP.
   */
  public static Answer post(Path socket, String host, String path, String json) throws IOException {
    return send(socket, host, "POST", path, Collections.<String, String>emptyMap(), json);
  }

  /**
   * Send a request with headers of its own, and wait for its answer.
   *
   * @param socket The socket file the service listens on.
   * @param host The name the request gives the service, for example {@code ledger}.
   * @param method The HTTP method, for example {@code POST} or {@code GET}.
   * @param path The path, ready for the request line, for example {@code /documents}.
   * @param headers Headers to send besides those of every request, for example {@code Idempotency-Key}.
   * @param json What to send, or null to send no body.
   * @return The service's answer, whatever its status.
   * @throws ConnectException Nobody listens on the socket file.
   * @throws SocketTimeoutException The service did not answer in time.
   * @throws IOException The request could not be sent, or the answer is not HTTP.
   */
  public static Answer send(
      Path socket, String host, String method, String path, Map<String, String> headers, String json)
      throws IOException {
    byte[] body = json == null ? new byte[0] : json.getBytes(StandardCharsets.UTF_8);
    StringBuilder head = new StringBuilder(method + " " + path + " HTTP/1.1\r\n");
    head.append("Host: ").append(host).append("\r\nAccept: */*\r\nConnection: close\r\n");
    if (json != null) {
      head.append("Content-Length: ").append(body.length).append("\r\nContent-Type: application/json\r\n");
    }
    for (Map.Entry<String, String> header : headers.entrySet()) {
      head.append(header.getKey()).append(": ").append(header.getValue()).append("\r\n");
    }
    ByteArrayOutputStream request = new ByteArrayOutputStream();
    request.write(head.append("\r\n").toString().getBytes(StandardCharsets.UTF_8));
    request.write(body);
    return read(exchange(socket, request.toByteArray()));
  }

  /** The one thread that carries every connection of this program to a socket file. It is made on first use. */
  private static final class Loop {
    static final EventLoopGroup ONE =
        new MultiThreadIoEventLoopGroup(1, new DefaultThreadFactory("socket-file", true), EpollIoHandler.newFactory());

    private Loop() {}
  }

  /** Keeps what the service sends, and hands it over when the service closes the connection. */
  private static final class Collect extends ChannelInboundHandlerAdapter {
    private final ByteArrayOutputStream received = new ByteArrayOutputStream();
    private final CompletableFuture<byte[]> answer = new CompletableFuture<>();

    @Override
    public void channelRead(ChannelHandlerContext context, Object message) throws IOException {
      ByteBuf part = (ByteBuf) message;
      try {
        part.readBytes(received, part.readableBytes());
      } finally {
        part.release();
      }
    }

    @Override
    public void channelInactive(ChannelHandlerContext context) {
      answer.complete(received.toByteArray());
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext context, Throwable error) {
      answer.completeExceptionally(error);
      context.close();
    }
  }

  /** Connect to the socket file, send the bytes, and return every byte that comes back until the service closes. */
  private static byte[] exchange(Path socket, byte[] request) throws IOException {
    if (!Epoll.isAvailable()) {
      throw new IOException("a socket file can be reached on Linux only: " + Epoll.unavailabilityCause());
    }
    Collect collect = new Collect();
    Bootstrap bootstrap = new Bootstrap().group(Loop.ONE).channel(EpollDomainSocketChannel.class).handler(collect);
    ChannelFuture connecting = bootstrap.connect(new DomainSocketAddress(socket.toString()));
    Channel channel = connecting.channel();
    try {
      if (!connecting.await(PATIENCE_SECONDS, TimeUnit.SECONDS)) {
        throw new ConnectException("no connection to " + socket + " in " + PATIENCE_SECONDS + " s");
      }
      if (!connecting.isSuccess()) {
        throw new ConnectException(why(connecting.cause()));
      }
      channel.writeAndFlush(Unpooled.wrappedBuffer(request));
      return collect.answer.get(PATIENCE_SECONDS, TimeUnit.SECONDS);
    } catch (TimeoutException late) {
      throw new SocketTimeoutException("no answer from " + socket + " in " + PATIENCE_SECONDS + " s");
    } catch (ExecutionException failed) {
      throw new IOException(failed.getCause().getMessage(), failed.getCause());
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      throw new IOException("stopped while waiting for " + socket, stopped);
    } finally {
      channel.close();
    }
  }

  /**
   * Say why a connection failed. The two usual reasons are said in the words Python has for them, so that a step's
   * failure reads the same whichever language ran it.
   */
  private static String why(Throwable cause) {
    if (cause instanceof FileNotFoundException) {
      return "[Errno 2] No such file or directory"; // the service has not run yet
    }
    String said = String.valueOf(cause.getMessage());
    return said.contains("Connection refused") ? "[Errno 111] Connection refused" : said; // it ran, and has stopped
  }

  /** Take an answer apart: its first line, its headers, and what follows them. */
  private static Answer read(byte[] bytes) throws IOException {
    String text = new String(bytes, StandardCharsets.ISO_8859_1); // one letter for each byte, so places are the same
    int end = text.indexOf("\r\n\r\n");
    String[] lines = end < 0 ? new String[0] : text.substring(0, end).split("\r\n");
    String[] first = lines.length == 0 ? new String[0] : lines[0].split(" ", 3);
    if (first.length < 2 || !first[0].startsWith("HTTP/")) {
      throw new IOException("the service closed the connection without an answer");
    }
    Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (int at = 1; at < lines.length; at++) {
      int colon = lines[at].indexOf(':');
      if (colon > 0) {
        headers.put(lines[at].substring(0, colon).trim(), lines[at].substring(colon + 1).trim());
      }
    }
    if ("chunked".equalsIgnoreCase(headers.get("Transfer-Encoding"))) {
      throw new IOException("the service answered in chunks, which this client does not read");
    }
    int status;
    try {
      status = Integer.parseInt(first[1]);
    } catch (NumberFormatException unreadable) {
      throw new IOException("the service's answer has no status: " + lines[0]);
    }
    String body = new String(Arrays.copyOfRange(bytes, end + 4, bytes.length), StandardCharsets.UTF_8);
    return new Answer(status, first.length > 2 ? first[2] : "", headers, body);
  }
}
