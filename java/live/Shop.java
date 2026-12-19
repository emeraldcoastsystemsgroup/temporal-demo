/*
 * The shop's checkout in the demonstration's Kubernetes: what runs, what it says, and the three changes allowed.
 * `live/shop.py` in Java, as far as the steps of a release and an incident use it.
 *
 * Every change can be asked for twice. `release` does nothing when that version runs already, `rollBack` names the
 * version to take back, and `restart` carries a key, so a step that is tried again after a crash does no harm.
 *
 * What only the page does stays in Python: breaking the checkout on purpose, repairing it, and numbering the next
 * small change.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import blocks.Kubernetes;
import blocks.Numbers;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.temporal.failure.ApplicationFailure;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import live.Shared.Release;

/** The checkout service, through an account that can change this one deployment and nothing else. */
public final class Shop {
  /** The service, and its deployment. */
  public static final String SERVICE = "checkout";

  /** The note on the deployment that lists its releases. */
  public static final String RECORD = "demo/releases";

  /** How many releases the note keeps. */
  public static final int RELEASES_KEPT = 6;

  /** How long new pods get to start, in seconds. */
  public static final int ROLLOUT_SECONDS = 60;

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final ObjectMapper ASCII = JsonMapper.builder().enable(JsonWriteFeature.ESCAPE_NON_ASCII).build();
  private static final Pattern LOGGED = Pattern.compile("(INFO|ERROR) .*", Pattern.DOTALL);

  private final Kubernetes cluster = new Kubernetes("shop");

  /** Connect to the cluster through the account that may change the checkout deployment and nothing else. */
  public Shop() {}

  /** Close the connection. */
  public void close() {
    cluster.close();
  }

  // ---------------------------------------------------------------------------------------------- looking

  /**
   * List the releases that were not taken back, newest first. The first one runs now.
   *
   * @return The releases.
   */
  public List<Release> releases() {
    return releases(cluster.deployment(SERVICE));
  }

  /**
   * Name the settings that production has. Their values stay where they are.
   *
   * @return The names, in the order of the alphabet.
   */
  public List<String> settings() {
    List<String> names = new ArrayList<>(settings(cluster.deployment(SERVICE)).keySet());
    Collections.sort(names);
    return names;
  }

  /**
   * Place test orders, and count those that fail.
   *
   * @param orders How many to place, one after the other.
   * @return How many were not answered with a total.
   */
  public int failures(int orders) {
    int failed = 0;
    for (int order = 0; order < orders; order++) {
      try {
        cluster.call(SERVICE, "POST", "/checkout", new LinkedHashMap<String, Object>());
      } catch (ApplicationFailure refused) {
        if (!Kubernetes.REFUSED.equals(refused.getType())) {
          throw refused;
        }
        failed += 1;
      }
    }
    return failed;
  }

  /**
   * Read the service's last lines. A line that repeats is listed once, with the number of times.
   *
   * @return The lines, the most frequent first.
   */
  public List<String> log() {
    return condense(cluster.log(SERVICE, 40));
  }

  // ---------------------------------------------------------------------------------------------- changing

  /**
   * Make this version the one that runs, and wait until it does.
   *
   * @param version The version.
   * @param by Who releases it.
   */
  public void release(String version, String by) {
    List<Release> releases = releases();
    if (!releases.get(0).version.equals(version)) {
      List<Release> with = new ArrayList<>();
      with.add(new Release(version, System.currentTimeMillis() / 1000.0, by));
      with.addAll(releases);
      run(with);
    }
    settled();
  }

  /**
   * Take back a version: the one before it runs again.
   *
   * @param version The version to take back. Nothing is changed when it does not run any more.
   * @return The version that runs now.
   */
  public String rollBack(String version) {
    List<Release> releases = releases();
    if (releases.get(0).version.equals(version)) {
      if (releases.size() < 2) {
        throw ApplicationFailure.newFailure("there is no release before " + version, "LookupError");
      }
      releases = releases.subList(1, releases.size());
      run(releases);
    }
    settled();
    return releases.get(0).version;
  }

  /**
   * Replace the running pods by new ones of the same version, and wait until they run.
   *
   * @param key The name of this restart. The same key again changes nothing.
   */
  public void restart(String key) {
    cluster.change(SERVICE, nested("spec", "template", "metadata", "annotations", "demo/restart", key));
    settled();
  }

  /** Wait until only the version that should run does. It fails when the new pods did not start in time. */
  public void settled() {
    long deadline = System.nanoTime() + ROLLOUT_SECONDS * 1_000_000_000L;
    while (System.nanoTime() < deadline) {
      if (cluster.rolledOut(SERVICE)) {
        return;
      }
      try {
        Thread.sleep(300);
      } catch (InterruptedException stopped) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("stopped while waiting for " + SERVICE, stopped);
      }
    }
    throw ApplicationFailure.newFailure(SERVICE + " did not start in " + ROLLOUT_SECONDS + " s", "TimeoutError");
  }

  /** Run the first of these releases, and write all of them on the deployment, in one change. */
  private void run(List<Release> releases) {
    Map<String, Object> release = new LinkedHashMap<>();
    release.put("name", "RELEASE");
    release.put("value", releases.get(0).version);
    Map<String, Object> container = new LinkedHashMap<>();
    container.put("name", "main");
    container.put("env", Collections.singletonList(release));
    Map<String, Object> change = nested("metadata", "annotations", RECORD, note(releases));
    change.put("spec", nested("template", "spec", "containers", Collections.singletonList(container)));
    cluster.change(SERVICE, change);
  }

  /** Make a map inside a map inside a map: the names on the way down, and the value at the end. */
  private static Map<String, Object> nested(Object... path) {
    Object value = path[path.length - 1];
    for (int at = path.length - 2; at >= 0; at--) {
      Map<String, Object> around = new LinkedHashMap<>();
      around.put((String) path[at], value);
      value = around;
    }
    @SuppressWarnings("unchecked")
    Map<String, Object> outermost = (Map<String, Object>) value;
    return outermost;
  }

  // ---------------------------------------------------------------------------------------------- reading

  /** Write the note with the releases, to the letter as Python writes it, so either language reads the other's. */
  static String note(List<Release> releases) {
    List<String> items = new ArrayList<>();
    try {
      for (Release one : releases.subList(0, Math.min(RELEASES_KEPT, releases.size()))) {
        String version = ASCII.writeValueAsString(one.version);
        String by = ASCII.writeValueAsString(one.by);
        items.add("{\"version\": " + version + ", \"at\": " + Numbers.repr(one.at) + ", \"by\": " + by + "}");
      }
    } catch (JsonProcessingException unwritable) {
      throw new IllegalStateException(unwritable);
    }
    return "[" + String.join(", ", items) + "]";
  }

  /** Read the settings of the service's container. */
  static Map<String, String> settings(Map<String, Object> deployment) {
    Object containers = part(part(part(part(deployment, "spec"), "template"), "spec"), "containers");
    Map<String, String> settings = new LinkedHashMap<>();
    for (Object item : (List<?>) part(((List<?>) containers).get(0), "env")) {
      Object value = part(item, "value");
      settings.put(String.valueOf(part(item, "name")), value == null ? "" : String.valueOf(value));
    }
    return settings;
  }

  /** Read the note with the releases. Without one, or when it is out of date, what runs is the only release known. */
  static List<Release> releases(Map<String, Object> deployment) {
    String running = settings(deployment).get("RELEASE");
    if (running == null) {
      throw ApplicationFailure.newFailure("'RELEASE'", "KeyError");
    }
    Object metadata = part(deployment, "metadata");
    Object annotations = part(metadata, "annotations");
    Object noted = annotations == null ? null : part(annotations, RECORD);
    List<Release> releases;
    try {
      releases = JSON.readValue(noted == null ? "[]" : String.valueOf(noted), new TypeReference<List<Release>>() {});
    } catch (JsonProcessingException unreadable) {
      throw ApplicationFailure.newFailure(String.valueOf(unreadable.getOriginalMessage()), "JSONDecodeError");
    }
    if (!releases.isEmpty() && releases.get(0).version.equals(running)) {
      return releases;
    }
    Instant made = Instant.parse(String.valueOf(part(metadata, "creationTimestamp")));
    double at = made.getEpochSecond() + made.getNano() / 1e9;
    return new ArrayList<>(Collections.singletonList(new Release(running, at, "the first installation")));
  }

  private static Object part(Object of, String name) {
    return of instanceof Map ? ((Map<?, ?>) of).get(name) : null;
  }

  /**
   * List every different line once, the most frequent first, with how often it came.
   *
   * @param lines The lines of a log.
   * @return Such as "14 times: ERROR checkout failed".
   */
  public static List<String> condense(List<String> lines) {
    Map<String, Integer> counts = new LinkedHashMap<>();
    for (String line : lines) {
      if (LOGGED.matcher(line).matches()) {
        counts.merge(strip(line), 1, Integer::sum);
      }
    }
    List<Map.Entry<String, Integer>> ordered = new ArrayList<>(counts.entrySet());
    // The sort keeps lines that came equally often in the order they first came, as Python's `most_common` does.
    Collections.sort(ordered, (one, other) -> other.getValue() - one.getValue());
    List<String> condensed = new ArrayList<>();
    for (Map.Entry<String, Integer> entry : ordered) {
      condensed.add(entry.getValue() > 1 ? entry.getValue() + " times: " + entry.getKey() : entry.getKey());
    }
    return condensed;
  }

  /** Take the white space off both ends of a text, as Python's {@code str.strip()} does. */
  private static String strip(String text) {
    int from = 0;
    int to = text.length();
    while (from < to && Advice.isSpace(text.charAt(from))) {
      from++;
    }
    while (to > from && Advice.isSpace(text.charAt(to - 1))) {
      to--;
    }
    return text.substring(from, to);
  }
}
