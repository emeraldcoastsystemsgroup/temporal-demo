/*
 * The shop's checkout service as the steps of a release need it: started with the settings of the tests, and asked
 * what a version changed.
 *
 * The service is `services/checkout.py` and is not written again. Python's steps make it inside their own process.
 * A Java step starts it the way the cluster does, `python -m services checkout`, on a free port of this computer,
 * makes the same requests over HTTP, and stops it. The variable `LIVE_PYTHON` names the Python that has the service;
 * without it that is the project's own, `.venv/bin/python`, and where there is none, `python3`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import blocks.Kubernetes;
import blocks.Kubernetes.Http;
import blocks.Settings;
import io.temporal.failure.ApplicationFailure;
import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** One copy of the checkout service that runs for the length of a test. */
final class Checkout implements AutoCloseable {
  /** The name of the failure when the service cannot be started at all. Such a step is tried again. */
  static final String NOT_STARTED = "CheckoutNotStarted";

  /** How long the service gets to start, and to answer one request, in milliseconds. */
  private static final int PATIENCE_MILLIS = 20_000;

  private final Process process;
  private final Path said;
  private final String address;

  /**
   * Start the service and wait until it answers.
   *
   * @param settings Its settings: the variables of its environment, {@code RELEASE} among them.
   * @throws Refused The service's own code refuses the settings, as a release whose number cannot be read.
   */
  Checkout(Map<String, String> settings) throws Refused {
    try {
      int port;
      try (ServerSocket free = new ServerSocket(0)) {
        port = free.getLocalPort();
      }
      said = Files.createTempFile("checkout-", ".log");
      List<String> command = Arrays.asList(python(), "-m", "services", "checkout", "--port", "" + port, "--grace", "1");
      ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(said.toFile());
      builder.environment().putAll(settings);
      process = builder.start();
      address = "http://127.0.0.1:" + port;
    } catch (IOException failed) {
      throw ApplicationFailure.newFailure("the checkout could not be started: " + failed.getMessage(), NOT_STARTED);
    }
    long deadline = System.nanoTime() + PATIENCE_MILLIS * 1_000_000L;
    while (!answers()) {
      if (!process.isAlive() || System.nanoTime() > deadline) {
        String last = lastLine();
        close();
        if (last.startsWith("ValueError: ")) {
          throw new Refused(last.substring("ValueError: ".length()));
        }
        throw ApplicationFailure.newFailure("the checkout did not start: " + last, NOT_STARTED);
      }
      try {
        Thread.sleep(50);
      } catch (InterruptedException stopped) {
        close();
        Thread.currentThread().interrupt();
        throw new IllegalStateException("stopped while the checkout started", stopped);
      }
    }
  }

  /** The service's own code said no to its settings. It is the message of Python's {@code ValueError}. */
  static final class Refused extends Exception {
    private static final long serialVersionUID = 1L;

    Refused(String message) {
      super(message);
    }
  }

  /**
   * Make one request to the service.
   *
   * @param method GET or POST.
   * @param path The path on the service.
   * @param body What to send, as JSON text. Null sends nothing.
   * @return The answer, whatever its status.
   */
  Http.Answer ask(String method, String path, String body) {
    Map<String, String> headers =
        body == null ? Collections.<String, String>emptyMap() : Collections.singletonMap("Content-Type",
            "application/json");
    byte[] sent = body == null ? null : body.getBytes(StandardCharsets.UTF_8);
    try {
      return Http.send(method, address + path, headers, sent, null, PATIENCE_MILLIS);
    } catch (IOException lost) {
      throw ApplicationFailure.newFailure("the checkout gave no answer: " + lost.getMessage(), NOT_STARTED);
    }
  }

  /** Stop the service, and forget what it said. */
  @Override
  public void close() {
    process.destroy();
    try {
      if (!process.waitFor(3, TimeUnit.SECONDS)) {
        process.destroyForcibly();
      }
      Files.deleteIfExists(said);
    } catch (InterruptedException stopped) {
      process.destroyForcibly();
      Thread.currentThread().interrupt();
    } catch (IOException kept) {
      said.toFile().deleteOnExit();
    }
  }

  /**
   * Show what a version changed: the line of code that adds up a basket. The service's own code says which.
   *
   * @param version The version.
   * @return The line.
   */
  static String change(String version) {
    String ask = "import sys; from services import checkout; print(checkout.change(sys.argv[1]))";
    try {
      Path answer = Files.createTempFile("checkout-", ".txt");
      try {
        Process asked =
            new ProcessBuilder(python(), "-c", ask, version)
                .redirectErrorStream(true)
                .redirectOutput(answer.toFile())
                .start();
        boolean ended = asked.waitFor(PATIENCE_MILLIS, TimeUnit.MILLISECONDS);
        String text = new String(Files.readAllBytes(answer), StandardCharsets.UTF_8).trim();
        if (!ended || asked.exitValue() != 0) {
          asked.destroyForcibly();
          List<String> lines = Kubernetes.splitLines(text);
          String last = lines.isEmpty() ? "no answer" : lines.get(lines.size() - 1);
          String type = last.startsWith("ValueError: ") ? "ValueError" : NOT_STARTED;
          throw ApplicationFailure.newFailure(last.replaceFirst("^ValueError: ", ""), type);
        }
        return text;
      } finally {
        Files.deleteIfExists(answer);
      }
    } catch (IOException failed) {
      throw ApplicationFailure.newFailure("the checkout's code could not be asked: " + failed.getMessage(),
          NOT_STARTED);
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("stopped while the checkout's code was asked", stopped);
    }
  }

  /** Say whether the service answers yet. */
  private boolean answers() {
    try {
      Map<String, String> none = Collections.emptyMap();
      return Http.send("GET", address + "/healthz", none, null, null, 1_000).status() == 200;
    } catch (IOException notYet) {
      return false;
    }
  }

  /** Read the last line the service wrote: when it could not start, that line says why. */
  private String lastLine() {
    try {
      process.waitFor(1, TimeUnit.SECONDS);
      List<String> lines = Kubernetes.splitLines(new String(Files.readAllBytes(said), StandardCharsets.UTF_8).trim());
      return lines.isEmpty() ? "it said nothing" : lines.get(lines.size() - 1);
    } catch (IOException unreadable) {
      return "it said nothing";
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      return "it said nothing";
    }
  }

  /** Find the Python that has the service. */
  private static String python() {
    String named = System.getenv(Shared.PYTHON_VARIABLE);
    if (named != null && !named.isEmpty()) {
      return named;
    }
    File own = Settings.ROOT.resolve(".venv").resolve("bin").resolve("python").toFile();
    return own.canExecute() ? own.toString() : "python3";
  }
}
