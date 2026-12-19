/*
 * A stack of undo steps: `blocks/undo.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import java.util.ArrayDeque;
import java.util.Deque;

/** What to take back, the newest first. */
public final class Undo {
  private final Deque<Runnable> steps = new ArrayDeque<>();

  /** Make one for a run of a workflow, with nothing to undo yet. */
  public Undo() {}

  /**
   * Remember how to take back the step that is about to start.
   *
   * @param step Takes the step back when it is run. It does nothing when the step changed nothing.
   */
  public void add(Runnable step) {
    steps.push(step);
  }

  /**
   * Take everything back, the newest first.
   *
   * @return How many steps were undone.
   */
  public int run() {
    int done = 0;
    while (!steps.isEmpty()) {
      steps.pop().run();
      done += 1;
    }
    return done;
  }
}
