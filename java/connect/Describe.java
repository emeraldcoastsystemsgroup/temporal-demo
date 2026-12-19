/*
 * Reads a product's description of its own API (OpenAPI 3, or its older form Swagger 2): `connect/describe.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package connect;

import blocks.Numbers;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The operations a description lists, and where the arguments of each one go. */
public final class Describe {
  /** The methods an operation can have, in the order a path's operations are read. */
  static final List<String> METHODS =
      Collections.unmodifiableList(Arrays.asList("get", "head", "put", "delete", "post", "patch"));

  /** The methods that do the same when a request arrives twice (RFC 9110, section 9.2.2). */
  static final Set<String> REPEATABLE =
      Collections.unmodifiableSet(new HashSet<>(Arrays.asList("GET", "HEAD", "PUT", "DELETE")));

  /** The name of the failure a wrong description or wrong arguments have. It is the name of Python's error. */
  public static final String WRONG = "ValueError";

  private static final Pattern PLACE = Pattern.compile("\\{([^}]+)\\}");
  private static final Pattern SCHEME = Pattern.compile("^[A-Za-z][A-Za-z0-9+.-]*:");
  private static final int ABOUT_LENGTH = 120;
  private static final int REFERENCES = 5;

  /** What a reference that leads nowhere stands for: a thing without a name or a place. */
  private static final JsonNode NOTHING = JsonNodeFactory.instance.objectNode();

  private Describe() {}

  /** A path with its arguments in it, and what goes into the query. */
  public static final class Request {
    /** The path, each argument written so that it stays one part of it. */
    public final String path;

    /** The arguments that go into the query, by name. */
    public final Map<String, Object> query;

    Request(String path, Map<String, Object> query) {
      this.path = path;
      this.query = query;
    }
  }

  /** One thing a product can do. */
  public static final class Operation {
    /** Its name in the description, or its method and path when it has none. */
    public final String name;

    /** The HTTP method, in capitals. */
    public final String method;

    /** The path, with the names to fill in between braces. */
    public final String path;

    /** What it does, in one line. */
    public final String about;

    /** The names of the arguments that go into the query. */
    public final List<String> query;

    /** Whether it takes a body. */
    public final boolean hasBody;

    Operation(String name, String method, String path, String about, List<String> query, boolean hasBody) {
      this.name = name;
      this.method = method;
      this.path = path;
      this.about = about;
      this.query = Collections.unmodifiableList(query);
      this.hasBody = hasBody;
    }

    /**
     * Say whether the request may be sent again when nobody knows if it arrived.
     *
     * @return True for GET, HEAD, PUT and DELETE.
     */
    public boolean repeatable() {
      return REPEATABLE.contains(method);
    }

    /**
     * List the names that have to be filled in in the path.
     *
     * @return The names, in the order they stand there.
     */
    public List<String> places() {
      List<String> names = new ArrayList<>();
      Matcher place = PLACE.matcher(path);
      while (place.find()) {
        names.add(place.group(1));
      }
      return names;
    }

    /**
     * Put the arguments where they belong.
     *
     * @param arguments The values, by their names.
     * @return The path, and what goes into the query.
     * @throws IllegalArgumentException One is missing, or the operation does not know it.
     */
    public Request request(Map<String, Object> arguments) {
      List<String> places = places();
      List<String> missing = new ArrayList<>();
      for (String place : places) {
        if (!arguments.containsKey(place)) {
          missing.add(place);
        }
      }
      Set<String> unknown = new TreeSet<>(arguments.keySet());
      unknown.removeAll(places);
      unknown.removeAll(query);
      if (!missing.isEmpty() || !unknown.isEmpty()) {
        List<String> wrong = new ArrayList<>();
        if (!missing.isEmpty()) {
          wrong.add("needs " + String.join(", ", missing));
        }
        if (!unknown.isEmpty()) {
          wrong.add("does not know " + String.join(", ", unknown));
        }
        throw new IllegalArgumentException(name + " " + String.join(" and ", wrong));
      }
      String filled = path;
      for (String place : places) {
        filled = filled.replace("{" + place + "}", quoted(written(arguments.get(place))));
      }
      Map<String, Object> asked = new LinkedHashMap<>();
      for (Map.Entry<String, Object> argument : arguments.entrySet()) {
        if (query.contains(argument.getKey())) {
          asked.put(argument.getKey(), argument.getValue());
        }
      }
      return new Request(filled, asked);
    }
  }

  /**
   * List what a product can do.
   *
   * @param description The parsed description.
   * @return The operations, by name, in the order of the description.
   * @throws IllegalArgumentException It is not a description of an API.
   */
  public static Map<String, Operation> read(JsonNode description) {
    JsonNode paths = description.get("paths");
    if (paths == null || !paths.isObject() || !(description.has("openapi") || description.has("swagger"))) {
      throw new IllegalArgumentException("this is not an OpenAPI or Swagger description");
    }
    String base = text(description, "basePath");
    if (base.isEmpty()) {
      base = pathOf(description.get("servers"));
    }
    base = base.replaceAll("/+$", "");
    Map<String, Operation> found = new LinkedHashMap<>();
    Iterator<Map.Entry<String, JsonNode>> every = paths.fields();
    while (every.hasNext()) {
      Map.Entry<String, JsonNode> path = every.next();
      JsonNode item = path.getValue();
      for (String method : METHODS) {
        if (!item.has(method)) {
          continue;
        }
        JsonNode entry = item.get(method);
        List<JsonNode> takes = new ArrayList<>();
        for (JsonNode holder : Arrays.asList(item, entry)) {
          JsonNode listed = holder.get("parameters");
          if (listed != null) {
            for (JsonNode one : listed) {
              takes.add(resolve(description, one));
            }
          }
        }
        String name = text(entry, "operationId");
        if (name.isEmpty()) {
          name = method + " " + path.getKey();
        }
        while (found.containsKey(name)) { // some descriptions use one name twice
          name += "_";
        }
        String about = text(entry, "summary");
        if (about.isEmpty()) {
          about = text(entry, "description");
        }
        about = squeezed(about);
        List<String> query = new ArrayList<>();
        boolean hasBody = entry.has("requestBody");
        for (JsonNode one : takes) {
          String place = text(one, "in");
          if (place.equals("query")) {
            query.add(text(one, "name"));
          }
          hasBody = hasBody || place.equals("body") || place.equals("formData");
        }
        // A description's "about" is cut as Python cuts it: by characters, of which some take two places in Java.
        int cut = about.offsetByCodePoints(0, Math.min(ABOUT_LENGTH, about.codePointCount(0, about.length())));
        found.put(
            name,
            new Operation(
                name, method.toUpperCase(Locale.ROOT), base + path.getKey(), about.substring(0, cut), query,
                hasBody));
      }
    }
    return found;
  }

  /** Find the path that comes before every other one in the first server's address. */
  private static String pathOf(JsonNode servers) {
    if (servers == null || !servers.isArray() || servers.size() == 0) {
      return "";
    }
    String address = text(servers.get(0), "url");
    Matcher scheme = SCHEME.matcher(address);
    String rest = scheme.find() ? address.substring(scheme.end()) : address;
    for (char mark : new char[] {'#', '?'}) {
      int at = rest.indexOf(mark);
      rest = at < 0 ? rest : rest.substring(0, at);
    }
    if (rest.startsWith("//")) {
      int slash = rest.indexOf('/', 2);
      return slash < 0 ? "" : rest.substring(slash);
    }
    return rest;
  }

  /** Follow a reference such as {@code #/components/parameters/page} to what it stands for. */
  private static JsonNode resolve(JsonNode description, JsonNode entry) {
    JsonNode current = entry;
    for (int followed = 0; followed < REFERENCES && current.has("$ref"); followed++) {
      // A reference may lead to another one, but not for ever.
      String reference = current.get("$ref").asText();
      JsonNode found = description;
      for (String part : (reference.startsWith("#/") ? reference.substring(2) : reference).split("/", -1)) {
        JsonNode next = found.get(part.replace("~1", "/").replace("~0", "~"));
        found = next == null ? NOTHING : next;
      }
      current = found;
    }
    return current;
  }

  /** Read a text of a description. Anything else that stands there, and nothing, count as an empty text. */
  private static String text(JsonNode holder, String name) {
    JsonNode value = holder == null ? null : holder.get(name);
    return value != null && value.isTextual() ? value.asText() : "";
  }

  /** Write a text with one space where it has any white space, and none at its ends. */
  private static String squeezed(String text) {
    return text.replaceAll("(?U)\\s+", " ").replaceAll("^ | $", "");
  }

  /**
   * Write a value as Python writes it into a text, because that is what the path of a request is made of.
   *
   * @param value A value as JSON has it.
   * @return {@code True} for true, {@code None} for nothing, a number without an exponent where Python writes none.
   */
  static String written(Object value) {
    if (value == null) {
      return "None";
    }
    if (value instanceof Boolean) {
      return (Boolean) value ? "True" : "False";
    }
    if (value instanceof Double || value instanceof Float) {
      return Numbers.repr(((Number) value).doubleValue());
    }
    return String.valueOf(value);
  }

  /**
   * Write a text so that it is one part of a path: everything but letters, digits and {@code -._~} as {@code %XX}.
   *
   * @param text The text.
   * @return The text, safe between two slashes.
   */
  static String quoted(String text) {
    StringBuilder safe = new StringBuilder();
    for (byte one : text.getBytes(StandardCharsets.UTF_8)) {
      char sign = (char) (one & 0xFF);
      boolean plain =
          (sign >= 'A' && sign <= 'Z')
              || (sign >= 'a' && sign <= 'z')
              || (sign >= '0' && sign <= '9')
              || "-._~".indexOf(sign) >= 0;
      if (plain) {
        safe.append(sign);
      } else {
        safe.append('%').append(String.format("%02X", one & 0xFF));
      }
    }
    return safe.toString();
  }
}
