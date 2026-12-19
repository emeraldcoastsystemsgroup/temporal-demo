/*
 * The demonstration's own Kubernetes (`bin/k3s up`): read and change a deployment, read a pod's log, call a service.
 * The part of `blocks/kubernetes.py` that the steps of `live` use, in Java.
 *
 * It speaks to one fixed address on this computer, with the account of one namespace: `shop` (`k3s/shop.yaml`) or
 * `business` (`k3s/cluster.yaml`). Each account is limited to its own namespace. It never reads this computer's kubectl
 * settings, so it cannot reach another cluster.
 *
 * Two variables of the environment move it, as a test moves Python's constants: `K3S_ADDRESS` names another address,
 * and `K3S_STATE` another folder with the accounts' tokens and the cluster's certificate.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.failure.ApplicationFailure;
import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

/** The cluster's API, as one namespace's account may use it. */
public final class Kubernetes {
  /** The cluster's API. {@code K3S_ADDRESS} names another one. */
  public static final String ADDRESS = named("K3S_ADDRESS", "https://127.0.0.1:26443");

  /** Where {@code bin/k3s} leaves each account's token, as {@code token-<namespace>}, and the cluster's certificate. */
  public static final Path STATE =
      Paths.get(named("K3S_STATE", Settings.ROOT.resolve("k3s").resolve("state").toString()));

  /** The name of the failure when Kubernetes is not there. It is the name of Python's exception. */
  public static final String NOT_RUNNING = "NotRunningError";

  /**
   * The name of the failure when the cluster, or a service in it, refuses a request: the name of Python's exception.
   */
  public static final String REFUSED = "HTTPStatusError";

  /** How long the cluster gets to answer one request, in milliseconds. */
  private static final int PATIENCE_MILLIS = 10_000;

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final TypeReference<LinkedHashMap<String, Object>> RECORD =
      new TypeReference<LinkedHashMap<String, Object>>() {};

  private final String namespace;

  /**
   * Prepare the connection. The token is read with every request, so new credentials of {@code bin/k3s} are used at
   * once.
   *
   * @param namespace The part of the cluster to work in.
   */
  public Kubernetes(String namespace) {
    this.namespace = namespace;
  }

  /**
   * Read a deployment: what should run, and how far that is.
   *
   * @param app The program.
   * @return The deployment, as Kubernetes describes it.
   */
  public Map<String, Object> deployment(String app) {
    return record(accepted(ask("GET", "/apis/apps/v1/namespaces/" + namespace + "/deployments/" + app, null, null)));
  }

  /**
   * Change a deployment. Items of its lists, such as settings, are matched by their names.
   *
   * @param app The program.
   * @param change The fields to change.
   */
  public void change(String app, Map<String, Object> change) {
    String path = "/apis/apps/v1/namespaces/" + namespace + "/deployments/" + app;
    accepted(ask("PATCH", path, change, "application/strategic-merge-patch+json"));
  }

  /**
   * Tell whether the last change has taken hold: only new pods run, and all of them are ready.
   *
   * @param app The program.
   * @return True when nothing of the old version is left.
   */
  public boolean rolledOut(String app) {
    Map<String, Object> found = deployment(app);
    Map<String, Object> status = part(found, "status");
    long wanted = whole(part(found, "spec").get("replicas"));
    for (String name : Arrays.asList("replicas", "updatedReplicas", "availableReplicas")) {
      if (whole(status.get(name)) != wanted) {
        return false;
      }
    }
    return whole(status.get("observedGeneration")) >= whole(part(found, "metadata").get("generation"));
  }

  /**
   * Read the last lines that the newest pod of a program wrote.
   *
   * @param app The program.
   * @param lines How many lines.
   * @return The lines, oldest first. Empty when no pod of the program runs.
   */
  public List<String> log(String app, int lines) {
    String pods = "/api/v1/namespaces/" + namespace + "/pods";
    String newest = null;
    long shortest = Long.MAX_VALUE;
    for (Object item : (List<?>) record(accepted(ask("GET", pods, null, null))).get("items")) {
      Map<String, Object> pod = record(item);
      Map<String, Object> labels = part(part(pod, "metadata"), "labels");
      if (part(pod, "metadata").get("deletionTimestamp") != null || !app.equals(labels.get("app"))) {
        continue; // a pod on its way out, or another program's
      }
      long uptime = uptime(part(pod, "status"));
      if (uptime < shortest) {
        shortest = uptime;
        newest = String.valueOf(part(pod, "metadata").get("name"));
      }
    }
    if (newest == null) {
      return new ArrayList<>();
    }
    String path = pods + "/" + newest + "/log?tailLines=" + lines + "&container=main";
    return splitLines(accepted(ask("GET", path, null, null)).text());
  }

  /**
   * Call a microservice through the cluster's API: none of them has an address outside.
   *
   * @param service The microservice to call.
   * @param method The HTTP method.
   * @param path The path on that service.
   * @param body What to send, as JSON. Null sends nothing.
   * @return The answer's JSON: a map, a list, a text, a number, or null.
   */
  public Object call(String service, String method, String path, Object body) {
    String where = "/api/v1/namespaces/" + namespace + "/services/" + service + ":80/proxy" + path;
    Http.Answer answer = accepted(ask(method, where, body, null));
    try {
      return JSON.readValue(answer.content(), Object.class);
    } catch (IOException unreadable) {
      throw ApplicationFailure.newFailure(service + " did not answer in JSON: " + unreadable.getMessage(),
          "ValueError");
    }
  }

  /** Close the connection. Every request has a connection of its own, so there is nothing left to close. */
  public void close() {}

  /** One request. The credentials are read each time, so those that {@code bin/k3s} has just written are used. */
  private Http.Answer ask(String method, String path, Object body, String contentType) {
    try {
      String token = new String(Files.readAllBytes(STATE.resolve("token-" + namespace)), StandardCharsets.UTF_8);
      SSLSocketFactory trust = trusting(STATE.resolve("ca.crt"));
      Map<String, String> headers = new LinkedHashMap<>();
      headers.put("Authorization", "Bearer " + token);
      byte[] sent = body == null ? null : JSON.writeValueAsBytes(body);
      if (sent != null) {
        headers.put("Content-Type", contentType == null ? "application/json" : contentType);
      }
      return Http.send(method, ADDRESS + path, headers, sent, trust, PATIENCE_MILLIS);
    } catch (IOException | GeneralSecurityException away) {
      throw ApplicationFailure.newFailure("Kubernetes is not running. Start it in a terminal: bin/k3s up", NOT_RUNNING);
    }
  }

  /** Pass an answer on, unless it is a refusal: that is raised as Python's HTTP library words it. */
  private static Http.Answer accepted(Http.Answer answer) {
    if (answer.status() >= 400) {
      throw ApplicationFailure.newFailure(answer.refusal(), REFUSED);
    }
    return answer;
  }

  /** Trust the cluster's own certificate, and no other. */
  private static SSLSocketFactory trusting(Path certificate) throws IOException, GeneralSecurityException {
    KeyStore trusted = KeyStore.getInstance(KeyStore.getDefaultType());
    trusted.load(null, null);
    int number = 0;
    try (InputStream file = new ByteArrayInputStream(Files.readAllBytes(certificate))) {
      for (Certificate one : CertificateFactory.getInstance("X.509").generateCertificates(file)) {
        trusted.setCertificateEntry("cluster-" + number++, one);
      }
    }
    TrustManagerFactory trust = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trust.init(trusted);
    SSLContext context = SSLContext.getInstance("TLS");
    context.init(null, trust.getTrustManagers(), null);
    return context.getSocketFactory();
  }

  /** For how many seconds a pod's first container has run. One that does not run counts as started just now. */
  private static long uptime(Map<String, Object> status) {
    Object containers = status.get("containerStatuses");
    if (!(containers instanceof List) || ((List<?>) containers).isEmpty()) {
      return 0;
    }
    Object running = part(record(((List<?>) containers).get(0)), "state").get("running");
    if (!(running instanceof Map)) {
      return 0;
    }
    Instant since = Instant.parse(String.valueOf(record(running).get("startedAt")));
    return Math.round((System.currentTimeMillis() - since.toEpochMilli()) / 1000.0);
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> record(Object value) {
    return value instanceof Map ? (Map<String, Object>) value : new LinkedHashMap<>();
  }

  private static Map<String, Object> record(Http.Answer answer) {
    try {
      return JSON.readValue(answer.content(), RECORD);
    } catch (IOException unreadable) {
      throw ApplicationFailure.newFailure("Kubernetes did not answer in JSON: " + unreadable.getMessage(),
          "ValueError");
    }
  }

  private static Map<String, Object> part(Map<String, Object> of, String name) {
    return record(of.get(name));
  }

  private static long whole(Object number) {
    return number instanceof Number ? ((Number) number).longValue() : 0;
  }

  private static String named(String variable, String fallback) {
    String value = System.getenv(variable);
    return value == null || value.isEmpty() ? fallback : value;
  }

  /**
   * Cut a text into its lines, as Python's {@code str.splitlines()} does.
   *
   * @param text The text.
   * @return The lines, without their ends.
   */
  public static List<String> splitLines(String text) {
    List<String> lines = new ArrayList<>();
    int from = 0;
    for (int at = 0; at < text.length(); at++) {
      char letter = text.charAt(at);
      boolean ends = letter == '\n' || letter == '\r' || letter == '\u000B' || letter == '\f'
          || (letter >= '\u001C' && letter <= '\u001E') || letter == '\u0085' || letter == ' ' || letter == ' ';
      if (ends) {
        lines.add(text.substring(from, at));
        if (letter == '\r' && at + 1 < text.length() && text.charAt(at + 1) == '\n') {
          at++;
        }
        from = at + 1;
      }
    }
    if (from < text.length()) {
      lines.add(text.substring(from));
    }
    return lines;
  }

  /**
   * One HTTP request on a connection of its own, and its answer.
   *
   * <p>Java's {@code HttpURLConnection} refuses the method PATCH, which changing a deployment needs, and so does a
   * product whose API changes things that way. So the request is written to a socket here: HTTP/1.1, one request for
   * each connection, the body with its length, the answer by its length, in chunks, or up to the connection's end.
   */
  public static final class Http {
    private Http() {}

    /** What a server answered. */
    public static final class Answer {
      private final int status;
      private final String reason;
      private final String url;
      private final Map<String, String> headers;
      private final byte[] content;

      Answer(int status, String reason, String url, Map<String, String> headers, byte[] content) {
        this.status = status;
        this.reason = reason;
        this.url = url;
        this.headers = headers;
        this.content = content;
      }

      /**
       * Return the HTTP status.
       *
       * @return The status, such as 200.
       */
      public int status() {
        return status;
      }

      /**
       * Return one header of the answer.
       *
       * @param name The header's name, in any case.
       * @return Its value, or an empty text when the answer has none.
       */
      public String header(String name) {
        return headers.getOrDefault(name.toLowerCase(Locale.ROOT), "");
      }

      /**
       * Return the answer's body.
       *
       * @return The bytes. Empty when there is none.
       */
      public byte[] content() {
        return content;
      }

      /**
       * Return the answer's body as text.
       *
       * @return The text.
       */
      public String text() {
        return new String(content, StandardCharsets.UTF_8);
      }

      /**
       * Describe a refusal as Python's HTTP library does when it raises one.
       *
       * @return The sentence, with the status and the address.
       */
      public String refusal() {
        String kind = status >= 500 ? "Server error" : "Client error";
        return kind + " '" + status + " " + reason + "' for url '" + url + "'\nFor more information check: "
            + "https://developer.mozilla.org/en-US/docs/Web/HTTP/Status/" + status;
      }
    }

    /**
     * Send one request and read its answer.
     *
     * @param method The HTTP method, PATCH included.
     * @param url The address, with its query.
     * @param headers The request's headers. Host, Content-Length and Connection are added here.
     * @param body What to send. Null sends nothing.
     * @param trust Makes the connection to an {@code https} address. Null trusts what this Java trusts.
     * @param patienceMillis How long connecting, and each wait for the answer, may take.
     * @return The answer, whatever its status.
     * @throws IOException Nobody answers, or the answer cannot be read.
     */
    public static Answer send(
        String method, String url, Map<String, String> headers, byte[] body, SSLSocketFactory trust, int patienceMillis)
        throws IOException {
      URL address = new URL(url);
      boolean secure = address.getProtocol().equals("https");
      int port = address.getPort() < 0 ? address.getDefaultPort() : address.getPort();
      String file = address.getFile().isEmpty() ? "/" : address.getFile();
      StringBuilder head = new StringBuilder(method).append(' ').append(file).append(" HTTP/1.1\r\n");
      head.append("Host: ").append(address.getHost());
      if (address.getPort() >= 0 && address.getPort() != address.getDefaultPort()) {
        head.append(':').append(port);
      }
      head.append("\r\nAccept: */*\r\nConnection: close\r\n");
      for (Map.Entry<String, String> header : headers.entrySet()) {
        if ((header.getKey() + header.getValue()).matches("(?s).*[\r\n].*")) {
          throw new IOException("a header of the request has a line break in it: " + header.getKey());
        }
        head.append(header.getKey()).append(": ").append(header.getValue()).append("\r\n");
      }
      boolean sends = body != null || method.equals("POST") || method.equals("PUT") || method.equals("PATCH");
      if (sends) {
        head.append("Content-Length: ").append(body == null ? 0 : body.length).append("\r\n");
      }
      head.append("\r\n");

      try (Socket plain = new Socket()) {
        plain.connect(new InetSocketAddress(address.getHost(), port), patienceMillis);
        plain.setSoTimeout(patienceMillis);
        Socket socket = plain;
        if (secure) {
          SSLSocketFactory factory = trust != null ? trust : (SSLSocketFactory) SSLSocketFactory.getDefault();
          SSLSocket wrapped = (SSLSocket) factory.createSocket(plain, address.getHost(), port, true);
          SSLParameters checked = wrapped.getSSLParameters();
          checked.setEndpointIdentificationAlgorithm("HTTPS"); // the certificate must be this address's own
          wrapped.setSSLParameters(checked);
          wrapped.startHandshake();
          socket = wrapped;
        }
        OutputStream out = socket.getOutputStream();
        out.write(head.toString().getBytes(StandardCharsets.UTF_8));
        if (body != null) {
          out.write(body);
        }
        out.flush();
        return read(new BufferedInputStream(socket.getInputStream()), method, url);
      }
    }

    /** Read an answer: its status, its headers, and its body in the form the headers announce. */
    private static Answer read(InputStream in, String method, String url) throws IOException {
      int status;
      String reason;
      Map<String, String> headers;
      do { // an answer may be preceded by notes with a status below 200, which have headers and no body
        String[] first = line(in).split(" ", 3);
        if (first.length < 2 || !first[0].startsWith("HTTP/")) {
          throw new IOException("not an HTTP answer");
        }
        try {
          status = Integer.parseInt(first[1]);
        } catch (NumberFormatException wrong) {
          throw new IOException("not an HTTP answer", wrong);
        }
        reason = first.length > 2 ? first[2] : "";
        headers = new LinkedHashMap<>();
        for (String header = line(in); !header.isEmpty(); header = line(in)) {
          int colon = header.indexOf(':');
          if (colon > 0) {
            headers.put(header.substring(0, colon).trim().toLowerCase(Locale.ROOT), header.substring(colon + 1).trim());
          }
        }
      } while (status < 200);

      ByteArrayOutputStream content = new ByteArrayOutputStream();
      String length = headers.get("content-length");
      if (method.equals("HEAD") || status == 204 || status == 304) {
        return new Answer(status, reason, url, headers, new byte[0]);
      }
      if ("chunked".equalsIgnoreCase(headers.get("transfer-encoding"))) {
        while (true) {
          String size = line(in);
          int semicolon = size.indexOf(';');
          int chunk = Integer.parseInt((semicolon < 0 ? size : size.substring(0, semicolon)).trim(), 16);
          if (chunk == 0) {
            break;
          }
          copy(in, content, chunk);
          line(in); // the line break after the chunk
        }
      } else if (length != null) {
        copy(in, content, Long.parseLong(length));
      } else {
        copy(in, content, Long.MAX_VALUE);
      }
      return new Answer(status, reason, url, headers, content.toByteArray());
    }

    /** Read one line of the answer's head, without its end. */
    private static String line(InputStream in) throws IOException {
      ByteArrayOutputStream line = new ByteArrayOutputStream();
      for (int next = in.read(); next != '\n'; next = in.read()) {
        if (next < 0) {
          if (line.size() == 0) {
            throw new IOException("the connection ended before the answer did");
          }
          break;
        }
        if (next != '\r') {
          line.write(next);
        }
      }
      return new String(line.toByteArray(), StandardCharsets.ISO_8859_1);
    }

    /** Copy so many bytes of the body, or all there are when the server did not say how many. */
    private static void copy(InputStream in, ByteArrayOutputStream to, long count) throws IOException {
      byte[] buffer = new byte[8192];
      long left = count;
      while (left > 0) {
        int read = in.read(buffer, 0, (int) Math.min(buffer.length, left));
        if (read < 0) {
          if (count != Long.MAX_VALUE) {
            throw new IOException("the connection ended before the answer did");
          }
          return;
        }
        to.write(buffer, 0, read);
        left -= read;
      }
    }
  }
}
