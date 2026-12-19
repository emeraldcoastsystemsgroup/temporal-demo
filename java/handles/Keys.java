/*
 * One keyring for each agent, and a worker that holds its own agent's keyring and no other. `handles/keys.py` in Java.
 *
 * Agent {@code a} reads {@code HANDLES_KEY_A} (its active key, in base64), {@code HANDLES_KEY_A_ID} (the name of the
 * active key's epoch, for example {@code epoch-2}) and {@code HANDLES_KEY_A_RETIRED} (the retired keys,
 * {@code epoch-1=base64,...}), the way {@code blocks.Codec.load} reads a keyring; agent {@code b} likewise. Without the
 * variables the demo makes a key file for each agent on first use ({@code STATE_DIR/keys/<agent>.key}), under the name
 * {@code epoch-1}: the file Python makes and reads.
 *
 * An epoch's name is {@code epoch-<n>}, and a handle holds the number: {@code BlobRef.keyEpoch} is n. 0 is not an
 * epoch: it means in the clear.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package handles;

import blocks.Codec;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** The keyrings of the agents. */
public final class Keys {
  /** The name of an agent's key when {@code HANDLES_KEY_<AGENT>_ID} is empty. */
  public static final String FIRST_EPOCH = "epoch-1";

  private static final Pattern EPOCH_NAME = Pattern.compile("epoch-([1-9][0-9]{0,8})");

  private Keys() {}

  /** The keys of one agent: the one that seals from now on, and the retired ones, which only open. */
  public static final class Keyring {
    private final String agent;
    private final int epoch;
    private final Map<Integer, byte[]> keys;

    /**
     * Keep an agent's keys.
     *
     * @param agent The agent.
     * @param epoch The active key's epoch: what new values are sealed under.
     * @param keys Each key by its epoch, the active one included.
     */
    public Keyring(String agent, int epoch, Map<Integer, byte[]> keys) {
      this.agent = agent;
      this.epoch = epoch;
      this.keys = Collections.unmodifiableMap(new TreeMap<>(keys));
    }

    /**
     * Name the agent.
     *
     * @return The agent.
     */
    public String agent() {
      return agent;
    }

    /**
     * Say which epoch seals from now on.
     *
     * @return The active key's epoch.
     */
    public int epoch() {
      return epoch;
    }

    /**
     * Find the key of one epoch.
     *
     * @param epoch The epoch.
     * @return Its key, or null when this keyring holds none of that epoch.
     */
    public byte[] key(int epoch) {
      return keys.get(epoch);
    }

    /**
     * Say which keys this keyring holds, without them: {@code agent a: epoch-2 seals, epoch-1 retired}.
     *
     * @return The line.
     */
    public String describe() {
      List<String> retired = new ArrayList<>();
      for (int old : keys.keySet()) {
        if (old != epoch) {
          retired.add(0, epochName(old));
        }
      }
      String said = "agent " + agent + ": " + epochName(epoch) + " seals";
      return retired.isEmpty() ? said : said + ", " + String.join(", ", retired) + " retired";
    }
  }

  /**
   * Name the environment variable of an agent's active key: {@code HANDLES_KEY_A}.
   *
   * @param agent The agent.
   * @return The variable's name. {@code _ID} and {@code _RETIRED} after it name the other two.
   * @throws IllegalArgumentException That is not an agent's name (a {@code ValueError} in Python).
   */
  public static String variable(String agent) {
    if (agent == null || !Shared.AGENT.matcher(agent).matches()) {
      throw new IllegalArgumentException(
          "'" + agent + "' is not an agent's name: small letters and digits, beginning with a letter");
    }
    return "HANDLES_KEY_" + agent.toUpperCase(Locale.ROOT);
  }

  /**
   * Find the demo's key file of an agent, used when its variable is empty.
   *
   * @param agent The agent.
   * @return {@code STATE_DIR/keys/<agent>.key}.
   */
  public static Path keyFile(String agent) {
    return Shared.STATE_DIR.resolve("keys").resolve(agent + ".key");
  }

  /**
   * Read an epoch's number from its name: {@code epoch-2} is 2.
   *
   * @param name The name.
   * @return The number.
   * @throws IllegalArgumentException The name is not {@code epoch-<n>} with n from 1.
   */
  public static int epochOf(String name) {
    Matcher found = EPOCH_NAME.matcher(name);
    if (!found.matches()) {
      throw new IllegalArgumentException("'" + name + "' is not a key epoch's name: epoch-1, epoch-2, ...");
    }
    return Integer.parseInt(found.group(1));
  }

  /**
   * Write an epoch's name: 2 is {@code epoch-2}.
   *
   * @param epoch The number.
   * @return The name.
   */
  public static String epochName(int epoch) {
    return "epoch-" + epoch;
  }

  /**
   * Read one agent's keyring, and no other's.
   *
   * @param agent The agent.
   * @return Its keyring.
   * @throws IllegalArgumentException The agent's name, an epoch's name or a retired key is not written as it must be.
   */
  public static Keyring load(String agent) {
    String name = variable(agent);
    String named = System.getenv(name + "_ID");
    int active = epochOf(named == null || named.isEmpty() ? FIRST_EPOCH : named);
    Map<Integer, byte[]> keys = new TreeMap<>();
    for (Map.Entry<String, byte[]> old : Codec.retiredKeys(name + "_RETIRED").entrySet()) {
      keys.put(epochOf(old.getKey()), old.getValue());
    }
    keys.put(active, Codec.loadKey(name, keyFile(agent)));
    return new Keyring(agent, active, keys);
  }
}
