/*
 * Programs for the tests of `Attach`: `tests/scripts.py` in Java. They know nothing about Temporal, and note what they
 * did.
 *
 * `tests/test_script_languages.py` runs them through `Attach` beside the Python ones, so they do the same and write the
 * same lines into the same file, the one the variable SCRIPT_LOG names.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package script;

import java.io.IOException;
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

/** Two small programs, {@code total} and {@code strict}, and the steps they share. */
public final class Scripts {
  private Scripts() {}

  /** The steps of both programs. */
  public interface Steps {
    /**
     * Add a number.
     *
     * @param result The sum so far.
     * @param number The number to add.
     * @return The new sum.
     */
    int addANumber(int result, int number);

    /**
     * Tell somebody. The first attempt fails.
     *
     * @param result What to tell.
     * @throws IOException It is the first attempt.
     */
    void tellSomebody(int result) throws IOException;
  }

  /**
   * Add numbers up, one by one.
   *
   * @param steps What carries out each step.
   * @param numbers The numbers.
   * @return The total.
   * @throws IOException Nobody could be told.
   */
  public static Map<String, Integer> total(Steps steps, List<Integer> numbers) throws IOException {
    int result = 0;
    for (int number : numbers) {
      result = steps.addANumber(result, number);
    }
    try {
      steps.tellSomebody(result);
    } catch (IOException nobody) {
      steps.tellSomebody(0); // the program's own handler must not see a step that is tried again
    }
    Map<String, Integer> added = new LinkedHashMap<>();
    added.put("total", result);
    return added;
  }

  /**
   * Give up on a number below zero.
   *
   * @param steps What carries out each step.
   * @param number The number.
   * @return The number and one more.
   */
  public static int strict(Steps steps, int number) {
    if (number < 0) {
      throw new IllegalStateException("below zero");
    }
    return steps.addANumber(number, 1);
  }

  /** The steps, carried out: each notes what it did. */
  public static final class Noted implements Steps {
    /** Make the steps. */
    public Noted() {}

    @Override
    public int addANumber(int result, int number) {
      note("add " + number);
      return sum(result, number);
    }

    @Override
    public void tellSomebody(int result) throws IOException {
      if (note("tell " + result) == 1) {
        throw new IOException("nobody answers");
      }
    }
  }

  /** Add two numbers. It is private, so it is not a step. */
  private static int sum(int first, int second) {
    return first + second;
  }

  /** Write it down. Returns how often that was done. */
  private static int note(String what) {
    Path path = Paths.get(System.getenv("SCRIPT_LOG"));
    try {
      List<String> lines = new ArrayList<>();
      if (Files.exists(path)) {
        String text = new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
        lines.addAll(text.isEmpty() ? Collections.<String>emptyList() : Arrays.asList(text.split("\n")));
      }
      lines.add(what);
      Files.write(path, String.join("\n", lines).getBytes(StandardCharsets.UTF_8));
      return Collections.frequency(lines, what);
    } catch (IOException unwritten) {
      throw new IllegalStateException(unwritten);
    }
  }
}
