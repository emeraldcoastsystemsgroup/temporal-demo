/*
 * What the tests run to compare the shared Java pieces with Python's: `tests/test_blocks_languages.py`.
 *
 *     ./bin/java blocks.Check numbers < numbers.txt      write each number the ways `Numbers` writes one
 *     ./bin/java blocks.Check totals < lists.txt         add each line's numbers as `Numbers.total` does
 *     ./bin/java blocks.Check count ledger.json 4000     add one to a file's count 4000 times, from four threads
 *
 * A number goes in and comes out as the sixteen hexadecimal digits of its bits, so nothing is lost on the way.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** The program the tests run. */
public final class Check {
  private static final int THREADS = 4;

  private Check() {}

  /**
   * Do one of the three checks.
   *
   * @param line {@code numbers}, {@code totals}, or {@code count} with a file and how often to add one.
   * @throws IOException The numbers cannot be read.
   * @throws InterruptedException The count was cut off.
   */
  public static void main(String[] line) throws IOException, InterruptedException {
    String check = line.length == 0 ? "" : line[0];
    PrintStream out = new PrintStream(System.out, false, "UTF-8");
    BufferedReader given = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
    if (check.equals("numbers")) {
      for (String text = given.readLine(); text != null; text = given.readLine()) {
        double number = number(text.trim());
        out.println(
            String.join(
                "\t",
                Numbers.money(number),
                Numbers.fixed(number, 3, false),
                Numbers.general(number),
                Numbers.significant(number, 3),
                Numbers.repr(number)));
      }
    } else if (check.equals("totals")) {
      for (String text = given.readLine(); text != null; text = given.readLine()) {
        String[] words = text.trim().split(" ");
        double[] numbers = new double[words.length];
        for (int at = 0; at < words.length; at++) {
          numbers[at] = number(words[at]);
        }
        out.println(String.format("%016x", Double.doubleToRawLongBits(Numbers.total(numbers))));
      }
    } else if (check.equals("count") && line.length == 3) {
      count(Paths.get(line[1]), Integer.parseInt(line[2]));
    } else {
      System.err.println("usage: blocks.Check numbers | totals | count <file> <times>");
      System.exit(2);
    }
    out.flush();
  }

  private static double number(String bits) {
    return Double.longBitsToDouble(Long.parseUnsignedLong(bits, 16));
  }

  /**
   * Add one to the file's {@code n} and to its {@code java}, {@code times} times in all, from several threads at once.
   */
  private static void count(Path file, int times) throws InterruptedException {
    ExecutorService threads = Executors.newFixedThreadPool(THREADS);
    for (int thread = 0; thread < THREADS; thread++) {
      threads.submit(
          () -> {
            for (int done = 0; done < times / THREADS; done++) {
              Store.update(
                  file,
                  data -> {
                    data.put("n", ((Number) data.getOrDefault("n", 0)).intValue() + 1);
                    data.put("java", ((Number) data.getOrDefault("java", 0)).intValue() + 1);
                    return null;
                  });
            }
          });
    }
    threads.shutdown();
    threads.awaitTermination(5, TimeUnit.MINUTES);
  }
}
