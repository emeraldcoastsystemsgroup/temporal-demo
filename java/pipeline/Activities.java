/*
 * The names of the five steps: the activities of `pipeline/activities.py`, under the names Python gives them.
 *
 * The workflow calls a step through this interface; `ActivitiesImpl` is what a Java worker runs for it. Inputs and
 * outputs must be serialisable (maps, lists, strings, numbers, classes with public fields), because Temporal records
 * them in the workflow's history: that recorded output is what the next step receives after a crash, without this
 * step running again.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package pipeline;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import java.util.Map;

/** The five steps. The record that flows from step to step gains a field at each. */
@ActivityInterface
public interface Activities {
  /**
   * Look up the customer.
   *
   * @param data The contract's record so far.
   * @return The record, with the customer's id added.
   */
  @ActivityMethod(name = "step1")
  Map<String, Object> step1(Map<String, Object> data);

  /**
   * Run a credit check.
   *
   * @param data The contract's record so far.
   * @return The record, with the credit score added.
   */
  @ActivityMethod(name = "step2")
  Map<String, Object> step2(Map<String, Object> data);

  /**
   * Price a quote.
   *
   * @param data The contract's record so far.
   * @return The record, with the price added.
   */
  @ActivityMethod(name = "step3")
  Map<String, Object> step3(Map<String, Object> data);

  /**
   * Create the contract.
   *
   * @param data The contract's record so far.
   * @return The record, with the contract's id added.
   */
  @ActivityMethod(name = "step4")
  Map<String, Object> step4(Map<String, Object> data);

  /**
   * Send the contract to the customer.
   *
   * @param data The contract's record so far.
   * @return The record, marked as sent.
   */
  @ActivityMethod(name = "step5")
  Map<String, Object> step5(Map<String, Object> data);
}
