/*
 * The products of `products.toml`: where each one is, how to sign in, and what it can do. `connect/products.py` in
 * Java.
 *
 * The list and the kept descriptions are data that both languages share: this reads Python's own files.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package connect;

import blocks.Kubernetes.Http;
import blocks.Settings;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import connect.Describe.Operation;
import connect.Describe.Request;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UnsupportedEncodingException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** The products that can be connected. */
public final class Products {
  /** Where the copies of the descriptions are kept, and the file that loses one answer. */
  public static final Path STATE = Settings.state(Shared.FEATURE);

  /** How long a description that was read counts as current, in seconds. */
  public static final long FRESH_SECONDS = 86_400;

  /** How long a product may take to answer one request, in milliseconds. */
  static final int PATIENCE_MILLIS = 15_000;

  /** How long reading a description may take, in milliseconds. GitHub's is 15 MB. */
  private static final int DESCRIPTION_MILLIS = 60_000;

  private static final ObjectMapper JSON = new ObjectMapper();

  private static Map<String, Product> read;

  private Products() {}

  /** One product. */
  public static final class Product {
    private final String id;
    private final String name;
    private final String about;
    private final String description;
    private final String signIn;
    private final String url;
    private final String keyFile;
    private Map<String, Operation> operations = Collections.emptyMap();
    private double readAt;

    Product(Map<?, ?> entry, String id) {
      this.id = id;
      this.name = given(entry, "name");
      this.about = given(entry, "about");
      this.description = given(entry, "description");
      this.signIn = given(entry, "sign_in");
      this.url = given(entry, "url");
      this.keyFile = given(entry, "key_file");
    }

    private static String given(Map<?, ?> entry, String name) {
      Object value = entry.get(name);
      return value == null ? "" : value.toString();
    }

    /**
     * Return the product's short name, the one an operation's name begins with.
     *
     * @return Such as {@code gitea}.
     */
    public String id() {
      return id;
    }

    /**
     * Return the product's name for people.
     *
     * @return Such as {@code Gitea}.
     */
    public String name() {
      return name;
    }

    /**
     * Return what the product is.
     *
     * @return One line.
     */
    public String about() {
      return about;
    }

    /**
     * Say where it is.
     *
     * @return The address without a slash at its end: the setting {@code <NAME>_URL}, else the file's. Empty when
     * nobody
     *     has said it.
     */
    public String address() {
      return Settings.setting(prefix() + "_URL", url).replaceAll("/+$", "");
    }

    /**
     * Return what signs in.
     *
     * @return The setting {@code <NAME>_KEY}, else what the product's key file holds. Empty when there is none.
     */
    public String key() {
      String set = Settings.setting(prefix() + "_KEY", "");
      Path file = Settings.ROOT.resolve(keyFile);
      if (!set.isEmpty() || keyFile.isEmpty() || !Files.isRegularFile(file)) {
        return set;
      }
      try {
        return new String(Files.readAllBytes(file), StandardCharsets.UTF_8).trim();
      } catch (IOException unreadable) {
        return "";
      }
    }

    /**
     * Say whether it can be called.
     *
     * @return True when it has an address and a key.
     */
    public boolean isConnected() {
      return !address().isEmpty() && !key().isEmpty();
    }

    /**
     * Say what its settings begin with.
     *
     * @return Such as {@code JIRA_SERVICE} for {@code jira-service}.
     */
    public String prefix() {
      return id.toUpperCase(Locale.ROOT).replace('-', '_');
    }

    /**
     * Send one request to the product, signed in.
     *
     * @param method The HTTP method.
     * @param path The path on the product's address.
     * @param query What goes into the query, by name.
     * @param body What to send, as it will be written in JSON. Null sends nothing.
     * @return The answer, whatever its status.
     * @throws IOException The product gave no answer.
     */
    public Http.Answer send(String method, String path, Map<String, Object> query, Object body) throws IOException {
      Map<String, String> headers = new LinkedHashMap<>();
      headers.put("User-Agent", "Java/" + System.getProperty("java.version"));
      String key = key();
      if (!key.isEmpty()) {
        headers.put("Authorization", signIn.replace("{key}", key));
      }
      byte[] sent = null;
      if (body != null) {
        sent = JSON.writeValueAsBytes(body);
        headers.put("Content-Type", "application/json");
      }
      String asked = asQuery(query);
      String whole = address() + path + (asked.isEmpty() ? "" : "?" + asked);
      return Http.send(method, whole, headers, sent, null, PATIENCE_MILLIS);
    }

    /**
     * Read what it can do, from its own description. A copy is kept, so it is there when the product is not.
     *
     * @return The operations, by name.
     * @throws IOException The description cannot be read, and there is no copy.
     */
    public synchronized Map<String, Operation> operations() throws IOException {
      Path kept = STATE.resolve(id + ".json");
      if (operations.isEmpty() && Files.isRegularFile(kept)) {
        readAt = Files.getLastModifiedTime(kept).toMillis() / 1000.0;
        operations = Describe.read(JSON.readTree(Files.readAllBytes(kept)));
      }
      if (System.currentTimeMillis() / 1000.0 - readAt > FRESH_SECONDS) {
        try {
          renew(kept);
        } catch (JsonProcessingException notJson) {
          throw notJson; // what came is not a description, which a kept copy does not excuse
        } catch (IOException away) {
          if (operations.isEmpty()) {
            throw away;
          }
        }
      }
      return operations;
    }

    /** Read the description again, and keep a copy. */
    private void renew(Path kept) throws IOException {
      boolean whole = description.matches("^[A-Za-z][A-Za-z0-9+.-]*://.*");
      URL from = whole ? new URL(description) : new URL(new URL(address() + "/"), description);
      HttpURLConnection asked = (HttpURLConnection) from.openConnection();
      asked.setConnectTimeout(DESCRIPTION_MILLIS);
      asked.setReadTimeout(DESCRIPTION_MILLIS);
      byte[] content;
      try {
        int status = asked.getResponseCode();
        if (status >= 400) {
          throw new Refused(status, asked.getResponseMessage(), from.toString());
        }
        try (InputStream body = asked.getInputStream()) {
          content = all(body);
        }
      } finally {
        asked.disconnect();
      }
      operations = Describe.read(JSON.readTree(content));
      readAt = System.currentTimeMillis() / 1000.0;
      Files.createDirectories(STATE);
      Files.write(kept, content);
    }

    /**
     * Carry out one operation, outside a workflow: for setting things up and for looking.
     *
     * @param operation The operation's name.
     * @param body What to send. Null sends nothing.
     * @param arguments The values for its path and its query.
     * @return The answer as it is in JSON, or null when it is empty.
     * @throws IOException The product gave no answer, or refused: then it is a {@code Refused}.
     */
    public Object call(String operation, Object body, Map<String, Object> arguments) throws IOException {
      Operation found = operations().get(operation);
      if (found == null) {
        throw new IllegalArgumentException("'" + operation + "'");
      }
      Request request = found.request(arguments);
      Http.Answer answer = send(found.method, request.path, request.query, body);
      if (answer.status() >= 400) {
        throw new Refused(answer.status(), "", address() + request.path);
      }
      return answer.content().length == 0 ? null : JSON.readValue(answer.content(), Object.class);
    }
  }

  /** A product's refusal of a request that was made outside a workflow. */
  public static final class Refused extends IOException {
    private static final long serialVersionUID = 1L;

    /** The HTTP status of the refusal. */
    private final int status;

    Refused(int status, String reason, String address) {
      super(("HTTP " + status + " " + reason).trim() + " for " + address);
      this.status = status;
    }

    /**
     * Return the HTTP status of the refusal.
     *
     * @return Such as 404.
     */
    public int status() {
      return status;
    }
  }

  /**
   * Read the list of products: {@code python/connect/products.toml}, or the file that {@code CONNECT_PRODUCTS} names.
   *
   * @return The products, by their short names. The same ones every time, so each keeps what it has read.
   */
  public static synchronized Map<String, Product> products() {
    if (read == null) {
      String named = System.getenv(Shared.PRODUCTS_VARIABLE);
      Path file =
          named != null && !named.isEmpty()
              ? Paths.get(named)
              : Settings.ROOT.resolve("python").resolve("connect").resolve("products.toml");
      Map<String, Product> listed = new LinkedHashMap<>();
      for (Map.Entry<?, ?> entry : toml(file).entrySet()) {
        String id = entry.getKey().toString();
        listed.put(id, new Product((Map<?, ?>) entry.getValue(), id));
      }
      read = Collections.unmodifiableMap(listed);
    }
    return read;
  }

  /**
   * Read a TOML file.
   *
   * <p>Jackson's reader for TOML comes with the SDK's settings library, and is there when a program runs, but not
   * when this file is compiled. So it is looked up by its name.
   */
  private static Map<?, ?> toml(Path file) {
    try {
      Class<?> reader = Class.forName("com.fasterxml.jackson.dataformat.toml.TomlMapper");
      ObjectMapper mapper = (ObjectMapper) reader.getConstructor().newInstance();
      return mapper.readValue(new String(Files.readAllBytes(file), StandardCharsets.UTF_8), Map.class);
    } catch (ReflectiveOperationException | IOException unreadable) {
      throw new IllegalStateException(file + " cannot be read: " + unreadable, unreadable);
    }
  }

  /**
   * Write arguments as the query of an address, the way Python's HTTP library writes them: {@code true} and {@code
   * false} in small letters, nothing for no value, one entry for each value of a list, a space as {@code +}.
   */
  static String asQuery(Map<String, Object> query) {
    List<String> pairs = new ArrayList<>();
    for (Map.Entry<String, Object> entry : query.entrySet()) {
      Object value = entry.getValue();
      List<?> values = value instanceof List ? (List<?>) value : Collections.singletonList(value);
      for (Object one : values) {
        String written = one == null ? "" : one instanceof Boolean ? one.toString() : Describe.written(one);
        pairs.add(encoded(entry.getKey()) + "=" + encoded(written));
      }
    }
    return String.join("&", pairs);
  }

  private static String encoded(String text) {
    try {
      return URLEncoder.encode(text, "UTF-8").replace("*", "%2A").replace("%7E", "~");
    } catch (UnsupportedEncodingException impossible) {
      throw new IllegalStateException(impossible);
    }
  }

  private static byte[] all(InputStream in) throws IOException {
    ByteArrayOutputStream content = new ByteArrayOutputStream();
    byte[] buffer = new byte[65_536];
    for (int count = in.read(buffer); count >= 0; count = in.read(buffer)) {
      content.write(buffer, 0, count);
    }
    return content.toByteArray();
  }
}
