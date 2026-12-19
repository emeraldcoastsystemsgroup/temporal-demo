/*
 * The small world the agent's tools run in, made with bubblewrap. `agent/sandbox.py` in Java.
 *
 * The model writes and runs programs of its own choosing. So every tool that works in the workspace runs in a sandbox:
 * the system's programs read-only, the conversation's own workspace as `/work` (and as `/tmp`), no network and none
 * of your files. Nothing in it can reach the model's keys, the order system or Temporal. A sandbox lives for one tool
 * call, and dies with the worker that started it.
 *
 * The program in there that reads, writes and lists files is the same for both languages: `python/agent/box/files.py`.
 * It is not Temporal work, so it is not written again.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import blocks.Numbers;
import blocks.Settings;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** One program in a sandbox of its own, and what it printed. */
public final class Sandbox {
  /** What every sandbox has in /opt. */
  public static final Path BOX = Settings.ROOT.resolve("python").resolve("agent").resolve("box");

  /** What the model is told about its work: the first message of every request. */
  public static final Path RULES = BOX.resolve("AGENTS.md");

  /** The program that reads, writes and lists files in the sandbox. */
  public static final Path FILES = BOX.resolve("files.py");

  /** Where the workspace is, as the sandbox sees it. */
  public static final String WORK = "/work";

  /** The few system settings programs need to run. */
  public static final List<String> SYSTEM =
      Collections.unmodifiableList(Arrays.asList(
          "/etc/alternatives", "/etc/ld.so.cache", "/etc/passwd", "/etc/group", "/etc/nsswitch.conf",
          "/etc/localtime"));

  /** The most bytes of output a tool may print. A program that prints more is stopped. */
  public static final int MOST_OUTPUT = 16 * 1024 * 1024;

  /** The exit code of a program that took too long, as {@code timeout} has it. */
  public static final int TOO_LONG = 124;

  /** The exit code Python gives a program that was killed: minus the signal's number. */
  public static final int KILLED = -9;

  /** How often the step's own thread says that it is alive while the program runs, in milliseconds. */
  private static final long BEAT_EVERY_MILLIS = 500;

  private Sandbox() {}

  /** How a program in the sandbox ended. */
  public static final class Ran {
    /** Its exit code. */
    public final int code;

    /** What it printed on its standard output and its standard error, together. */
    public final String printed;

    Ran(int code, String printed) {
      this.code = code;
      this.printed = printed;
    }
  }

  /**
   * Build the command that runs a program in a sandbox of its own.
   *
   * @param workspace The conversation's workspace. The program sees it as {@code /work} and {@code /tmp}, and nothing
   *     else that it may change.
   * @param argv The program and its arguments, as the sandbox sees them.
   * @return The command.
   */
  public static List<String> command(Path workspace, List<String> argv) {
    List<String> words = new ArrayList<>(Arrays.asList(
        "bwrap", "--unshare-all", "--die-with-parent", "--new-session", "--clearenv"));
    words.addAll(Arrays.asList("--ro-bind", "/usr", "/usr", "--proc", "/proc", "--dev", "/dev"));
    for (String name : new String[] {"bin", "lib", "sbin", "lib64"}) {
      if (Files.exists(Paths.get("/", name))) {
        words.addAll(Arrays.asList("--symlink", "usr/" + name, "/" + name));
      }
    }
    for (String path : SYSTEM) {
      words.addAll(Arrays.asList("--ro-bind-try", path, path));
    }
    words.addAll(Arrays.asList("--bind", workspace.toString(), WORK, "--bind", workspace.toString(), "/tmp"));
    words.addAll(Arrays.asList("--ro-bind", FILES.toString(), "/opt/files.py"));
    Map<String, String> variables = new LinkedHashMap<>();
    variables.put("HOME", WORK);
    variables.put("PATH", "/usr/bin:/bin");
    variables.put("LANG", "C.UTF-8");
    variables.put("TMPDIR", "/tmp");
    for (Map.Entry<String, String> variable : variables.entrySet()) {
      words.addAll(Arrays.asList("--setenv", variable.getKey(), variable.getValue()));
    }
    words.addAll(Arrays.asList("--remount-ro", "/", "--chdir", WORK));
    words.addAll(argv);
    return words;
  }

  /**
   * Run a program in a sandbox, and collect what it prints.
   *
   * <p>A cancel, a time limit or too much output stops it at once, with everything it started. The program runs and
   * is read on threads of their own, while the step's own thread says twice a second that it is alive: a blocking
   * read would not hear of a cancel.
   *
   * @param workspace The conversation's workspace.
   * @param argv The program and its arguments.
   * @param seconds How long it may take.
   * @param given What it reads from its standard input.
   * @param waiting What to do twice a second while it runs. What it throws stops the program, and goes on.
   * @return Its exit code, and what it printed.
   */
  public static Ran run(Path workspace, List<String> argv, double seconds, byte[] given, Runnable waiting) {
    Process process;
    try {
      Files.createDirectories(workspace);
      process = new ProcessBuilder(command(workspace, argv)).redirectErrorStream(true).start();
    } catch (IOException failed) {
      throw new UncheckedIOException(failed);
    }
    Reading printed = new Reading(process.getInputStream());
    Thread reader = new Thread(printed, "sandbox output");
    reader.setDaemon(true);
    reader.start();
    Thread writer = new Thread(() -> feed(process.getOutputStream(), given), "sandbox input");
    writer.setDaemon(true);
    writer.start();
    long deadline = System.nanoTime() + Math.round(seconds * 1e9);
    boolean killed = false;
    boolean late = false;
    try {
      while (reader.isAlive() && System.nanoTime() < deadline) {
        reader.join(Math.max(1, Math.min(BEAT_EVERY_MILLIS, (deadline - System.nanoTime()) / 1_000_000)));
        if (reader.isAlive()) {
          waiting.run();
        }
      }
      if (printed.tooMuch()) {
        process.destroyForcibly();
        killed = true;
      }
      long left = Math.max(1, (deadline - System.nanoTime()) / 1_000_000);
      late = reader.isAlive() || !process.waitFor(left, TimeUnit.MILLISECONDS);
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      late = true;
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
        try {
          process.waitFor();
        } catch (InterruptedException stopped) {
          Thread.currentThread().interrupt();
        }
      }
    }
    try {
      reader.join(1000);
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
    }
    if (killed) {
      return new Ran(KILLED, printed.text() + "\n(stopped: it printed more than " + MOST_OUTPUT / 1_048_576 + " MB)");
    }
    if (late) {
      return new Ran(TOO_LONG, printed.text() + "\n(stopped after " + Numbers.general(seconds) + " s)");
    }
    return new Ran(process.exitValue(), printed.text());
  }

  /** Hand a program what it reads, then close its input. A program that stops reading early is no failure. */
  private static void feed(OutputStream input, byte[] given) {
    try (OutputStream into = input) {
      into.write(given);
    } catch (IOException ignored) {
      // the program ended, or closed its input, before it read everything
    }
  }

  /** Reads what a program prints until it ends, or until it printed too much. */
  private static final class Reading implements Runnable {
    private final InputStream from;
    private final ByteArrayOutputStream read = new ByteArrayOutputStream();

    Reading(InputStream from) {
      this.from = from;
    }

    @Override
    public void run() {
      byte[] piece = new byte[65536];
      try (InputStream in = from) {
        for (int count = in.read(piece); count >= 0; count = in.read(piece)) {
          synchronized (read) {
            read.write(piece, 0, count);
            if (read.size() > MOST_OUTPUT) {
              return;
            }
          }
        }
      } catch (IOException closed) {
        // the program was stopped
      }
    }

    /** Say whether more was printed than a tool may print. */
    boolean tooMuch() {
      synchronized (read) {
        return read.size() > MOST_OUTPUT;
      }
    }

    /** Give what was read, with every byte that is not UTF-8 replaced, as Python's {@code errors="replace"}. */
    String text() {
      synchronized (read) {
        return new String(read.toByteArray(), StandardCharsets.UTF_8);
      }
    }
  }
}
