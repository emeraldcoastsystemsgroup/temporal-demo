/*
 * The steps of a training run. They are not written in Java: these are the Python activities of
 * `python/training/activities.py`, named here so that the workflow can call them.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package training;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import training.Shared.Difference;
import training.Shared.Plan;
import training.Shared.Segment;
import training.Shared.Trained;
import training.Shared.TrainingRequest;

/** The Python activities, each under the name its function has in Python. No class in Java implements this. */
@ActivityInterface
public interface Activities {
  /**
   * Fix the version of the data and the rows of every step.
   *
   * @param request The run.
   * @return The plan, with the checkpoint nothing was trained into.
   */
  @ActivityMethod(name = "plan_training")
  Plan planTraining(TrainingRequest request);

  /**
   * Train to the next checkpoint, or stop at a bad section.
   *
   * @param segment The steps, and the checkpoint they start from.
   * @return The checkpoint after them, or the step that ran into rows that are far off.
   */
  @ActivityMethod(name = "train_steps")
  Trained trainSteps(Segment segment);

  /**
   * Measure an adapter on the rows that were held back.
   *
   * @param request The run.
   * @param checkpoint The adapter's checkpoint.
   * @return The loss.
   */
  @ActivityMethod(name = "measure")
  double measure(TrainingRequest request, String checkpoint);

  /**
   * Say which rows differ between two versions of the table.
   *
   * @param table The table's address.
   * @param older The version the run reads.
   * @param newer The version it is to go on with.
   * @return The rows that changed, were removed, or were added.
   */
  @ActivityMethod(name = "compare_versions")
  Difference compareVersions(String table, int older, int newer);
}
