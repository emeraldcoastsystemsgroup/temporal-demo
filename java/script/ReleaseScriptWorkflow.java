/*
 * The name of the release script's workflow: that of `script/workflow.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package script;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.util.Map;

/** One release of one version, as the script does it. */
@WorkflowInterface
public interface ReleaseScriptWorkflow {
  /**
   * Release a version: build it, check it, roll it out region by region, and tell the team.
   *
   * @param version The version to release.
   * @return The version, its regions and the number of checks that passed, as the script returns them.
   */
  @WorkflowMethod(name = "ReleaseScriptWorkflow")
  Map<String, Object> run(String version);
}
