/*
 * The options of a command line, the way Python's `argparse` reads them: `--name w2`, `--name=w2`, `--no-wait`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** A program's options: declare each one, then read the command line. */
public final class Args {
  private final String description;
  private final Map<String, String> values = new LinkedHashMap<>();
  private final Map<String, String> helps = new LinkedHashMap<>();
  private final List<String> flags = new ArrayList<>();

  /**
   * Start with no options.
   *
   * @param description What the program does, for {@code --help}.
   */
  public Args(String description) {
    this.description = description;
  }

  /**
   * Declare an option that takes a value.
   *
   * @param name Its name with the dashes, for example {@code --name}.
   * @param fallback Its value when it is not given. May be null.
   * @param help What it does, for {@code --help}.
   * @return These options, to declare the next one.
   */
  public Args option(String name, String fallback, String help) {
    values.put(name, fallback);
    helps.put(name, help);
    return this;
  }

  /**
   * Declare an option that is given or not, without a value.
   *
   * @param name Its name with the dashes, for example {@code --no-wait}.
   * @param help What it does, for {@code --help}.
   * @return These options, to declare the next one.
   */
  public Args flag(String name, String help) {
    flags.add(name);
    values.put(name, null);
    helps.put(name, help);
    return this;
  }

  /**
   * Read the command line. On {@code --help} it prints the options and ends the program; on an option it does not
   * know, or
   * one without its value, it says so and ends the program with status 2, as {@code argparse} does.
   *
   * @param line The words of the command line.
   * @return These options, with the values that were given.
   */
  public Args parse(String[] line) {
    for (int at = 0; at < line.length; at++) {
      String word = line[at];
      int equals = word.indexOf('=');
      String name = equals > 0 ? word.substring(0, equals) : word;
      if (word.equals("--help") || word.equals("-h")) {
        System.out.println(usage());
        System.exit(0);
      }
      if (!helps.containsKey(name)) {
        refuse("unrecognized arguments: " + word);
      }
      if (flags.contains(name)) {
        values.put(name, "yes");
      } else if (equals > 0) {
        values.put(name, word.substring(equals + 1));
      } else if (at + 1 < line.length) {
        values.put(name, line[++at]);
      } else {
        refuse("argument " + name + ": expected one argument");
      }
    }
    return this;
  }

  /**
   * Read an option's value.
   *
   * @param name Its name with the dashes.
   * @return The value, or null when it has none.
   */
  public String text(String name) {
    return values.get(name);
  }

  /**
   * Read an option's value as a whole number.
   *
   * @param name Its name with the dashes.
   * @return The number.
   */
  public int whole(String name) {
    try {
      return Integer.parseInt(values.get(name));
    } catch (NumberFormatException wrong) {
      throw refuse("argument " + name + ": invalid int value: '" + values.get(name) + "'");
    }
  }

  /**
   * Read an option's value as a number.
   *
   * @param name Its name with the dashes.
   * @return The number.
   */
  public double number(String name) {
    try {
      return Double.parseDouble(values.get(name));
    } catch (NumberFormatException wrong) {
      throw refuse("argument " + name + ": invalid float value: '" + values.get(name) + "'");
    }
  }

  /**
   * Say whether an option was given.
   *
   * @param name Its name with the dashes.
   * @return True when it was given, or has a value.
   */
  public boolean given(String name) {
    return values.get(name) != null;
  }

  private String usage() {
    StringBuilder text = new StringBuilder(description).append("\n\noptions:\n");
    for (Map.Entry<String, String> option : helps.entrySet()) {
      String name = option.getKey() + (flags.contains(option.getKey()) ? "" : " VALUE");
      String fallback = values.get(option.getKey());
      String help = option.getValue() + (fallback == null ? "" : " (default: " + fallback + ")");
      text.append(String.format("  %-28s %s%n", name, help));
    }
    return text.toString().trim();
  }

  private IllegalArgumentException refuse(String why) {
    System.err.println("error: " + why);
    System.exit(2);
    return new IllegalArgumentException(why);
  }
}
