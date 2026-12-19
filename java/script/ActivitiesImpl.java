/*
 * The release script's functions as activities: `script/activities.py` in Java. Each is one call to
 * `Release.Systems`, the program as it is.
 *
 * A function takes its time and blocks while it does, so it runs on a thread of its own while the activity heartbeats:
 * a worker that dies is noticed in seconds, and the step is run again on another one.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package script;

import blocks.Work;
import io.temporal.activity.Activity;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** What a Java worker runs for each step of the release script. */
public final class ActivitiesImpl implements Activities {
  /** The program's own steps, as they are. */
  private final Release.Systems systems = new Release.Systems();

  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  @Override
  public String build(String version) {
    return run(() -> systems.buildThePackage(version));
  }

  @Override
  public int check(String archive) {
    return run(() -> systems.runTheChecks(archive));
  }

  @Override
  public Void deploy(String archive, String region) {
    return run(
        () -> {
          systems.rollItOut(archive, region);
          return null;
        });
  }

  @Override
  public Void announce(String version, int regions) {
    return run(
        () -> {
          systems.tellTheTeam(version, regions);
          return null;
        });
  }

  /**
   * Run one of the program's steps on a thread of its own, and tell Temporal twice a second meanwhile that the step is
   * alive. A cancel is heard here; a step that is under way then finishes by itself, and what it returns is not kept.
   */
  private static <T> T run(Callable<T> step) {
    FutureTask<T> doing = new FutureTask<>(step);
    Thread program = new Thread(doing, "a step of the release");
    program.setDaemon(true);
    program.start();
    try {
      while (true) {
        Work.heartbeat(null);
        try {
          return doing.get(Work.HEARTBEAT_EVERY_MILLIS, TimeUnit.MILLISECONDS);
        } catch (TimeoutException atWork) {
          continue;
        }
      }
    } catch (ExecutionException failed) {
      Throwable cause = failed.getCause();
      throw cause instanceof RuntimeException ? (RuntimeException) cause : Activity.wrap(cause);
    } catch (InterruptedException stopped) {
      Thread.currentThread().interrupt();
      throw Activity.wrap(stopped);
    }
  }
}
