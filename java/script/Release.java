/*
 * A release program, as many teams have one: `./bin/java script.Release 2.4`. `script/release.py` in Java.
 *
 * Nothing here knows about Temporal. If the computer stops in the middle, somebody has to find out which regions are
 * done; released through `Start`, with `Worker` running, each step is an activity and the release goes on by itself.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package script;

import blocks.Settings;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The release of one version: {@code release} says what is done in which order, and {@code Systems} does it. */
public final class Release {
  /**
   * What was done, one line for each finished step, in place of real systems that changed. The script in Python
   * writes the same file.
   */
  public static final Path LOG = Settings.state("script").resolve("release.log");

  /** Where a version runs. */
  public static final List<String> REGIONS =
      Collections.unmodifiableList(Arrays.asList("us-east", "eu-west", "ap-south"));

  /** How long each pretend step takes. */
  public static final double SECONDS = 1.0;

  private Release() {}

  /** What a release has done for it, step by step. Each step changes something outside this program. */
  public interface Steps {
    /**
     * Build the package.
     *
     * @param version The version to build.
     * @return The package's file name.
     */
    String buildThePackage(String version);

    /**
     * Run the checks.
     *
     * @param archive The package to check.
     * @return How many checks passed.
     */
    int runTheChecks(String archive);

    /**
     * Roll it out.
     *
     * @param archive The package to roll out.
     * @param region The region to roll it out to.
     */
    void rollItOut(String archive, String region);

    /**
     * Tell the team.
     *
     * @param version The version that was released.
     * @param regions How many regions run it.
     */
    void tellTheTeam(String version, int regions);
  }

  /**
   * Release the version the command line names, and print what was released.
   *
   * @param line The command line: the version.
   */
  public static void main(String[] line) {
    try {
      System.out.println(release(new Systems(), line[0]));
    } catch (IllegalStateException notReleased) {
      System.err.println(notReleased.getMessage());
      System.exit(1);
    }
  }

  /**
   * Release a version: build it, check it, roll it out region by region, and tell the team.
   *
   * @param steps What carries out each step.
   * @param version The version to release.
   * @return The version, its regions and the number of checks that passed.
   */
  public static Map<String, Object> release(Steps steps, String version) {
    String archive = steps.buildThePackage(version);
    int passed = steps.runTheChecks(archive);
    if (passed < 200) {
      throw new IllegalStateException("only " + passed + " checks passed: " + version + " is not released");
    }
    for (String region : REGIONS) {
      steps.rollItOut(archive, region);
    }
    steps.tellTheTeam(version, REGIONS.size());
    Map<String, Object> released = new LinkedHashMap<>();
    released.put("version", version);
    released.put("regions", REGIONS);
    released.put("checks", passed);
    return released;
  }

  /** The steps, carried out: each takes a moment and notes what it did, in place of a real system that changed. */
  public static final class Systems implements Steps {
    /** Make the systems. */
    public Systems() {}

    @Override
    public String buildThePackage(String version) {
      carryOut("build " + version);
      return "shop-" + version + ".tar";
    }

    @Override
    public int runTheChecks(String archive) {
      carryOut("check " + archive);
      return 214;
    }

    @Override
    public void rollItOut(String archive, String region) {
      carryOut("deploy " + archive + " to " + region);
    }

    @Override
    public void tellTheTeam(String version, int regions) {
      carryOut("announce " + version + " in " + regions + " regions");
    }
  }

  /** Take a moment, and note it down. */
  private static void carryOut(String what) {
    try {
      Thread.sleep(Math.round(SECONDS * 1000));
      Files.createDirectories(LOG.getParent());
      byte[] line = (what + "\n").getBytes(StandardCharsets.UTF_8);
      Files.write(LOG, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    } catch (IOException unwritten) {
      throw new UncheckedIOException(unwritten);
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(stopped);
    }
    System.out.println(what);
  }
}
