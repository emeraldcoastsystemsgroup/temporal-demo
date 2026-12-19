/*
 * What Cline's library knows about model providers, as far as a step needs it: the list of providers, the address
 * under which the library's service offers one, the word its callers have to know, and how a setting is named.
 * The part of `agent/library.py` and `agent/harnesses.py` that `agent/models.py` calls, in Java.
 *
 * The service itself is one program for the workers of both languages, and stays what it is:
 * `python -m agent.library`. The list is the same file that the Python reads, `library-<version>.json` in the state
 * folder, and whichever language needs it first has `python/agent/cline/catalogue.mjs` print it.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import blocks.Settings;
import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Cline's library for model providers, read from Java. */
public final class Library {
  /** Where the script is that prints what the library knows. */
  public static final Path CODE = Settings.ROOT.resolve("python").resolve("agent").resolve("cline");

  /** Where npm keeps the library, seen from a folder above Cline's program. */
  public static final String PACKAGE = "node_modules/@cline/llms";

  /** The name people type to start Cline, and the folder its package keeps the program in. */
  private static final String CLINE = "cline";

  /** How long the script may take to print the list, in seconds. */
  private static final int PRINT_SECONDS = 60;

  /** The list of each copy of the library that was read, by its folder. A copy is read once. */
  private static final Map<Path, Map<String, Map<String, Object>>> READ = new HashMap<>();

  private Library() {}

  /**
   * Read where the service listens: {@code LIBRARY_PORT}, or 8420.
   *
   * @return The port.
   */
  public static int port() {
    return Integer.parseInt(Settings.setting("LIBRARY_PORT", "8420"));
  }

  /**
   * Give the address under which the service offers one provider's models.
   *
   * @param providerId The provider's id in the library.
   * @return The address, as the one of a chat-completions server.
   */
  public static String address(String providerId) {
    return "http://127.0.0.1:" + port() + "/" + providerId;
  }

  /**
   * Read the word that callers of the service have to know, and make one the first time.
   *
   * <p>The service uses the keys in {@code .env}, so not every program on this computer may call it.
   *
   * @return The word.
   */
  public static String token() {
    Path path = Shared.STATE_DIR.resolve("library.token");
    try {
      if (!Files.exists(path)) {
        Files.createDirectories(path.getParent());
        Path draft = path.resolveSibling("library." + ProcessId.OWN);
        Files.deleteIfExists(draft);
        Files.createFile(draft, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
        byte[] random = new byte[32];
        new SecureRandom().nextBytes(random);
        Files.write(draft, Base64.getUrlEncoder().withoutPadding().encode(random));
        try {
          Files.createLink(path, draft); // fails when another process was first, and then its word counts
        } catch (FileAlreadyExistsException theirs) {
          // The other process's word is read below.
        } finally {
          Files.delete(draft);
        }
      }
      return new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
    } catch (IOException failed) {
      throw new UncheckedIOException(failed);
    }
  }

  /**
   * Name the setting that holds a field of a provider. {@code serve.mjs} has the same rule.
   *
   * @param providerId The provider's id, such as {@code bedrock}.
   * @param path The field, as the library calls it, such as {@code aws.accessKey}.
   * @return The setting's name, such as {@code BEDROCK_AWS_ACCESS_KEY}.
   */
  public static String fieldSetting(String providerId, String path) {
    String field = path.equals("baseUrl") ? "url" : path.replaceAll("([a-z])([A-Z])", "$1_$2");
    return (providerId + "_" + field).replaceAll("[^A-Za-z0-9]", "_").toUpperCase(Locale.ROOT);
  }

  /**
   * Find the library: inside the Cline harness, or next to it, wherever npm has put it.
   *
   * @return The package's folder, or null when Cline or Node.js is not installed.
   */
  public static Path folder() {
    Path program = cline();
    if (program == null || which("node") == null) {
      return null;
    }
    for (Path parent = program.getParent(); parent != null; parent = parent.getParent()) {
      Path found = parent.resolve(PACKAGE);
      if (Files.isDirectory(found)) {
        return found;
      }
    }
    return null;
  }

  /**
   * Read every provider the library knows, by its id.
   *
   * @return For each one its {@code name}, the {@code fields} of its settings, its {@code models} and more; see {@code
   * catalogue.mjs}. Empty
   *     without the library.
   */
  public static Map<String, Map<String, Object>> catalogue() {
    Path found = folder();
    if (found == null) {
      return new LinkedHashMap<>();
    }
    synchronized (READ) {
      if (!READ.containsKey(found)) {
        READ.put(found, read(found));
      }
      return READ.get(found);
    }
  }

  /** Read the list of one copy of the library, and have it printed when its version is new. */
  private static Map<String, Map<String, Object>> read(Path found) {
    Map<String, Map<String, Object>> known = new LinkedHashMap<>();
    try {
      Object described = Text.parse(new String(Files.readAllBytes(found.resolve("package.json")),
          StandardCharsets.UTF_8));
      Path path = Shared.STATE_DIR.resolve("library-" + Text.map(described).get("version") + ".json");
      if (!Files.exists(path)) {
        Path draft = path.resolveSibling(path.getFileName().toString().replaceAll("\\.json$", "") + "."
            + ProcessId.OWN);
        Files.createDirectories(path.getParent());
        if (!printed(found, draft)) {
          return known;
        }
        Files.move(draft, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
      }
      for (Object each : Text.list(Text.parse(new String(Files.readAllBytes(path), StandardCharsets.UTF_8)))) {
        Map<String, Object> entry = Text.map(each);
        known.put(String.valueOf(entry.get("id")), entry);
      }
      return known;
    } catch (IOException failed) {
      throw new UncheckedIOException(failed);
    }
  }

  /** Have Node.js print the list into a file. Says whether it did. */
  private static boolean printed(Path found, Path into) throws IOException {
    Path complaints = Files.createTempFile("catalogue", ".err");
    try {
      Process node =
          new ProcessBuilder("node", CODE.resolve("catalogue.mjs").toString(), found.toString())
              .redirectOutput(into.toFile())
              .redirectError(complaints.toFile())
              .start();
      boolean ended = node.waitFor(PRINT_SECONDS, TimeUnit.SECONDS);
      if (!ended) {
        node.destroyForcibly();
      }
      if (!ended || node.exitValue() != 0) {
        String said = Text.strip(new String(Files.readAllBytes(complaints), StandardCharsets.UTF_8));
        System.err.println("the list of providers could not be read: " + Text.last(said, 300));
        Files.deleteIfExists(into);
        return false;
      }
      return true;
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      Files.deleteIfExists(into);
      return false;
    } finally {
      Files.deleteIfExists(complaints);
    }
  }

  /**
   * Find Cline's program: the one {@code CLINE_PATH} names, else the one on the path, and inside npm's package the
   * program itself.
   *
   * @return The program, or null when it is not on this computer.
   */
  private static Path cline() {
    String named = Settings.setting(CLINE.toUpperCase(Locale.ROOT) + "_PATH", "");
    Path found = named.isEmpty() ? which(CLINE) : Paths.get(named);
    if (found == null || !Files.exists(found)) {
      return null;
    }
    try {
      Path real = found.toRealPath();
      Path inner = real.resolveSibling("." + CLINE);
      return Files.exists(inner) ? inner : real;
    } catch (IOException gone) {
      return null;
    }
  }

  /** Find a program on the path, as a shell does. Null when there is none of that name. */
  private static Path which(String program) {
    String path = System.getenv("PATH");
    for (String folder : (path == null ? "" : path).split(File.pathSeparator)) {
      Path candidate = Paths.get(folder.isEmpty() ? "." : folder).resolve(program);
      if (Files.isRegularFile(candidate) && Files.isExecutable(candidate)) {
        return candidate;
      }
    }
    return null;
  }

  /** This process's number, which makes the name of a draft file its own. */
  private static final class ProcessId {
    static final String OWN = own();

    private static String own() {
      // Java 8 has no call for it; the name of the running Java begins with it on every Java there is.
      String name = java.lang.management.ManagementFactory.getRuntimeMXBean().getName();
      int at = name.indexOf('@');
      return at > 0 ? name.substring(0, at) : name;
    }
  }
}
