/*
 * The release's name in Temporal, and what a client may ask it and send it: those of `live/release.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import blocks.AsksAPerson;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/** A release: test it, a model's advice, a person's yes, deploy, check, take back. */
@WorkflowInterface
public interface ReleaseWorkflow extends AsksAPerson {
  /**
   * Release one version of the checkout.
   *
   * @param version The version, such as 1.4.1.
   * @return How it ended, in one line.
   */
  @WorkflowMethod(name = "ReleaseWorkflow")
  String run(String version);
}
