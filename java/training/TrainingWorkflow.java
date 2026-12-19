/*
 * The training run as a client sees it: how it is started, what a person may tell it, and what it answers.
 *
 * The names are those of the Python workflow in `python/training/workflows.py`, so a page or a command line cannot tell
 * which language a run is written in. It chooses one by the task queue it starts the run on.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package training;

import blocks.AsksAPerson;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.UpdateMethod;
import io.temporal.workflow.UpdateValidatorMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.util.Map;
import training.Shared.Section;
import training.Shared.TrainingRequest;
import training.Shared.TrainingResult;

/**
 * A training run: one way to start it, three things a person may tell it, and four questions it answers.
 *
 * <p>The answer to its question, {@code decide}, and the question itself, {@code awaiting}, are those of every
 * workflow that asks
 * a person: {@code AsksAPerson} has them.
 */
@WorkflowInterface
public interface TrainingWorkflow extends AsksAPerson {
  /**
   * Train in segments with a checkpoint after each; leave bad rows out, and repeat only the steps built on them.
   *
   * @param request The run: its data, its size, and how often it saves a checkpoint.
   * @return The finished adapter's checkpoint, how good it is, and what was left out on the way.
   */
  @WorkflowMethod(name = "TrainingWorkflow")
  TrainingResult run(TrainingRequest request);

  /**
   * Leave a section out from here on, and take back every step that was built on it.
   *
   * @param section The rows a person names.
   * @return What the run did about it, in words.
   */
  @UpdateMethod(name = "take_out")
  String takeOut(Section section);

  /**
   * Refuse a section that is not in the data, or that changes nothing. Nothing of it reaches the history.
   *
   * @param section The rows a person names.
   */
  @UpdateValidatorMethod(updateName = "take_out")
  void mayTakeOut(Section section);

  /**
   * Go on with another version of the table, and take back every step built on a row that differs.
   *
   * @param newer The version to go on with.
   * @return What the run did about it, in words.
   */
  @UpdateMethod(name = "use_version")
  String useVersion(int newer);

  /**
   * Refuse the version the run reads already.
   *
   * @param newer The version to go on with.
   */
  @UpdateValidatorMethod(updateName = "use_version")
  void mayUseVersion(int newer);

  /**
   * Say how far the run is.
   *
   * @return The steps kept, the checkpoint after them, the version of the data, and what was left out.
   */
  @QueryMethod(name = "progress")
  Map<String, Object> progress();

  /**
   * Say what the run holds that its table does not.
   *
   * @return The progress, the table's address, every checkpoint that is kept, and each time the run went back.
   */
  @QueryMethod(name = "record")
  Map<String, Object> record();

  /**
   * Say in one line where the run is.
   *
   * @return The line.
   */
  @QueryMethod(name = "stage")
  String stage();
}
