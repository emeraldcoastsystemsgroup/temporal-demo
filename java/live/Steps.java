/*
 * The names of the steps of a release and an incident: the activities of `live/steps.py`, under Python's names.
 *
 * A workflow calls a step through this interface; `StepsImpl` is what a Java worker runs for it. Because the names
 * are Python's, a Python worker's steps answer a Java workflow, and these answer a Python workflow.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import java.util.List;
import live.Shared.Evidence;
import live.Shared.Release;
import live.Shared.Review;

/** Each one thing done to, or asked about, the shop's checkout. */
@ActivityInterface
public interface Steps {
  /**
   * Start the new version with the test settings, and try it.
   *
   * <p>A test that fails is an answer, not an outage: trying again gives the same answer, so the release stops. The
   * failure is named {@code TestFailed} and is not tried again.
   *
   * @param version The version to test.
   * @return What was checked.
   */
  @ActivityMethod(name = "run_tests")
  String runTests(String version);

  /**
   * Ask the model to compare the change with production's settings.
   *
   * @param version The version to review.
   * @return The risk, and one sentence of advice.
   */
  @ActivityMethod(name = "review_release")
  Review reviewRelease(String version);

  /**
   * Run this version in production.
   *
   * @param version The version.
   * @return What runs now.
   */
  @ActivityMethod(name = "deploy")
  String deploy(String version);

  /**
   * Take this version back, and run the one before it.
   *
   * @param version The version to take back.
   * @return The version that runs now.
   */
  @ActivityMethod(name = "roll_back")
  String rollBack(String version);

  /**
   * Place a few test orders, and read what the service wrote about them.
   *
   * @return Every different line once, with how often it came.
   */
  @ActivityMethod(name = "read_log")
  List<String> readLog();

  /**
   * List what was released, when, and by whom.
   *
   * @return The releases, newest first. The first one runs now.
   */
  @ActivityMethod(name = "list_releases")
  List<Release> listReleases();

  /**
   * Ask the model what to do about the incident.
   *
   * @param evidence What is known.
   * @return The likely cause, the line that shows it, and one of the fixes that exist.
   */
  @ActivityMethod(name = "ask_model")
  Shared.Advice askModel(Evidence evidence);

  /**
   * Carry out one of the fixes that exist. For any other the failure is named {@code NoSuchFix} and is not tried again:
   * asking again would not make one.
   *
   * @param fix The fix that a person chose.
   * @param version The version that ran when the evidence was collected.
   * @return What was done.
   */
  @ActivityMethod(name = "apply_fix")
  String applyFix(String fix, String version);

  /**
   * Place test orders in production, and see whether every one of them is answered.
   *
   * @return True when none fails.
   */
  @ActivityMethod(name = "checkout_works")
  Boolean checkoutWorks();
}
