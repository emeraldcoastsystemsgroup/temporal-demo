/*
 * What a page uses to show a workflow's open question and to answer it: the query and the update of `blocks/human.py`.
 *
 * A workflow's own interface extends this one, and its class extends `HumanTask`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.UpdateMethod;
import io.temporal.workflow.UpdateValidatorMethod;
import java.util.Map;

/** The names under which every workflow that asks a person is asked and answered. */
public interface AsksAPerson {
  /**
   * Return the open question and its options, or null when nothing waits for a person.
   *
   * @return The question, its options and how long it waits.
   */
  @QueryMethod(name = "awaiting")
  Map<String, Object> awaiting();

  /**
   * Record a person's decision.
   *
   * @param choice One of the options of the open question.
   * @return A confirmation for the caller.
   */
  @UpdateMethod(name = "decide")
  String decide(String choice);

  /**
   * Refuse a decision when nothing is waiting or the choice is not offered.
   *
   * @param choice The choice to check.
   */
  @UpdateValidatorMethod(updateName = "decide")
  void mayDecide(String choice);
}
