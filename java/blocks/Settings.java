/*
 * Where the project's folder is, and its settings: the part of `blocks/settings.py` that Java programs need.
 *
 * A variable of the environment wins over the `.env` file, as in Python. The file's values are not put in the
 * environment.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/** The project's folder, the folders of the stand-in systems, and the settings. */
public final class Settings {
  /** The project's folder: the one that holds {@code python/}, {@code java/} and {@code .env}. */
  public static final Path ROOT = root();

  private Settings() {}

  /**
   * Find the folder where a feature's stand-in systems keep their files. The Python and the Java workers of a feature
   * use the same one, so a bank's ledger is one ledger whichever language charged.
   *
   * @param feature The feature's folder name, for example {@code tour}.
   * @return The folder named by the variable {@code TOUR_STATE}, else the feature's {@code state} folder in
   * {@code python/}.
   */
  public static Path state(String feature) {
    String named = System.getenv(feature.toUpperCase(Locale.ROOT) + "_STATE");
    if (named != null && !named.isEmpty()) {
      return Paths.get(named);
    }
    return ROOT.resolve("python").resolve(feature).resolve("state");
  }

  /**
   * Read one setting.
   *
   * @param name Its name.
   * @param fallback What it is when nobody has set it.
   * @return The environment's value, else the file's, else the fallback.
   */
  public static String setting(String name, String fallback) {
    String value = System.getenv(name);
    if (value == null || value.isEmpty()) {
      value = file().get(name);
    }
    return value == null || value.isEmpty() ? fallback : value;
  }

  /** Find the settings file. {@code ENV_FILE} names another one. */
  private static Path envFile() {
    String named = System.getenv("ENV_FILE");
    return named != null && !named.isEmpty() ? Paths.get(named) : ROOT.resolve(".env");
  }

  /**
   * Read the file's {@code NAME=value} lines. A value may stand in quotes; a line that starts with {@code #} is a
   * comment.
   */
  private static Map<String, String> file() {
    Map<String, String> values = new LinkedHashMap<>();
    Path path = envFile();
    if (!Files.isRegularFile(path)) {
      return values;
    }
    try {
      for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
        String text = line.trim();
        int equals = text.indexOf('=');
        if (text.isEmpty() || text.startsWith("#") || equals < 1) {
          continue;
        }
        String name = text.substring(0, equals).trim();
        if (name.startsWith("export ")) {
          name = name.substring(7).trim();
        }
        values.put(name, unquoted(text.substring(equals + 1).trim()));
      }
    } catch (IOException unreadable) {
      return values;
    }
    return values;
  }

  private static String unquoted(String value) {
    boolean quoted = value.length() >= 2 && (value.startsWith("\"") || value.startsWith("'"));
    if (quoted && value.endsWith(value.substring(0, 1))) {
      return value.substring(1, value.length() - 1);
    }
    int comment = value.indexOf(" #");
    return comment < 0 ? value : value.substring(0, comment).trim();
  }

  /**
   * Find the project's folder: {@code TEMPORAL_DEMO_ROOT}, else the folder above this class that holds pyproject.toml.
   */
  private static Path root() {
    String named = System.getenv("TEMPORAL_DEMO_ROOT");
    if (named != null && !named.isEmpty()) {
      return Paths.get(named).toAbsolutePath();
    }
    Path from;
    try {
      from = Paths.get(Settings.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    } catch (URISyntaxException | RuntimeException unknown) {
      from = Paths.get("");
    }
    for (Path folder = from.toAbsolutePath(); folder != null; folder = folder.getParent()) {
      if (Files.isRegularFile(folder.resolve("pyproject.toml"))) {
        return folder;
      }
    }
    return Paths.get("").toAbsolutePath();
  }
}
