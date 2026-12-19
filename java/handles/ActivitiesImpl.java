/*
 * The activity of one agent's worker: resolve a handle, work on the plaintext, seal the result.
 * `handles/activities.py` in Java.
 *
 * The step is made for one keyring, the worker's own: {@code new ActivitiesImpl(Keys.load("a"))} is agent a's step,
 * and it cannot open a handle of agent b, whose key it does not hold.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package handles;

import agent.Shared.BlobRef;
import handles.Keys.Keyring;
import java.nio.charset.StandardCharsets;

/** What a Java worker of one agent runs for the step, with that agent's keyring and no other. */
public final class ActivitiesImpl implements Activities {
  private final Keyring keyring;

  /**
   * Keep the worker's keyring.
   *
   * @param keyring The keyring of the worker's agent.
   */
  public ActivitiesImpl(Keyring keyring) {
    this.keyring = keyring;
  }

  @Override
  public BlobRef work(BlobRef task) {
    String text = new String(Sealed.get(task, keyring), StandardCharsets.UTF_8);
    return Sealed.put(Shared.report(text).getBytes(StandardCharsets.UTF_8), keyring);
  }
}
