/*
 * `ReleaseScriptWorkflow`: the release script's order and its one rule, as a workflow. `script/workflow.py` in Java.
 *
 * `Release.release` builds, checks, rolls out region by region and tells the team. This is the same order, step by
 * step, each step an activity around the program's own method. A worker that dies in the middle of the loop takes
 * nothing with it: another one goes on at the region where it stopped, and no region is rolled out twice.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package script;

import blocks.Policy;
import io.temporal.failure.ApplicationFailure;
import java.util.LinkedHashMap;
import java.util.Map;

/** One release of one version, as the script does it. */
public final class ReleaseScriptWorkflowImpl implements ReleaseScriptWorkflow {
  /** How long one step of the script may take. */
  public static final double STEP_SECONDS = Release.SECONDS + 5;

  /** Make the workflow. The worker makes one for each run it carries out. */
  public ReleaseScriptWorkflowImpl() {}

  @Override
  public Map<String, Object> run(String version) {
    String archive = step("build " + version).build(version);
    int passed = step("check " + archive).check(archive);
    if (passed < Shared.FEWEST_CHECKS) {
      String why = "only " + passed + " checks passed: " + version + " is not released";
      throw ApplicationFailure.newNonRetryableFailure(why, "NotReleased");
    }
    for (String region : Release.REGIONS) {
      step("deploy " + archive + " to " + region).deploy(archive, region);
    }
    int regions = Release.REGIONS.size();
    step("announce " + version + " in " + regions + " regions").announce(version, regions);
    Map<String, Object> released = new LinkedHashMap<>();
    released.put("version", version);
    released.put("regions", Release.REGIONS);
    released.put("checks", passed);
    return released;
  }

  /** Make the steps for one step of the release, under its label. */
  private static Activities step(String label) {
    return Policy.steps(Activities.class, STEP_SECONDS, label);
  }
}
