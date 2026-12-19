/*
 * The names of the release script's steps: the activities of `script/activities.py`, under the names Python gives
 * them.
 *
 * The workflow calls a step through this interface; `ActivitiesImpl` is what a Java worker runs for it. Because the
 * names are Python's, a Python worker's steps answer a Java workflow, and these answer a Python workflow.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package script;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

/** The script's functions, as steps. */
@ActivityInterface
public interface Activities {
  /**
   * Build the package.
   *
   * @param version The version to build.
   * @return The package's file name.
   */
  @ActivityMethod(name = "build")
  String build(String version);

  /**
   * Run the checks.
   *
   * @param archive The package to check.
   * @return How many checks passed.
   */
  @ActivityMethod(name = "check")
  int check(String archive);

  /**
   * Roll it out to one region.
   *
   * @param archive The package to roll out.
   * @param region The region to roll it out to.
   * @return Nothing. It is {@code Void}, not {@code void}, so that one empty value is recorded, as Python records one.
   */
  @ActivityMethod(name = "deploy")
  Void deploy(String archive, String region);

  /**
   * Tell the team.
   *
   * @param version The version that was released.
   * @param regions How many regions run it.
   * @return Nothing, recorded as one empty value.
   */
  @ActivityMethod(name = "announce")
  Void announce(String version, int regions);
}
