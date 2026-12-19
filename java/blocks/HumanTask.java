/*
 * The class a workflow extends when it asks a person: `HumanTask` of `blocks/human.py` in Java.
 *
 * `human.ask(...)` pauses until someone decides or time runs out.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import java.util.Map;

/** A workflow that can ask a person, with the query and the update a page uses for it. */
public abstract class HumanTask implements AsksAPerson {
  /** The open question, and the wait for its answer. */
  protected final Human human = new Human();

  /** Make the part that asks a person, for the workflow that extends it. */
  protected HumanTask() {}

  @Override
  public Map<String, Object> awaiting() {
    return human.awaiting();
  }

  @Override
  public String decide(String choice) {
    human.record(choice);
    return "recorded: " + choice;
  }

  @Override
  public void mayDecide(String choice) {
    human.check(choice);
  }
}
