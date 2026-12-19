/*
 * The names of one statement's steps: the activities of `batch/activities.py`, under the names Python gives them.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package batch;

import batch.Shared.Statement;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

/** The steps of one statement. */
@ActivityInterface
public interface Activities {
  /**
   * Make the document.
   *
   * @param statement The customer's statement to render.
   * @return The document's name.
   */
  @ActivityMethod(name = "render_statement")
  String renderStatement(Statement statement);

  /**
   * Send it. The document's name is the mail service's duplicate check, so a repeated request sends nothing.
   *
   * @param statement The customer's statement.
   * @param document The document's name, from {@code renderStatement}.
   * @return What the mail service answered: {@code sent}, or {@code already sent}.
   */
  @ActivityMethod(name = "send_statement")
  String sendStatement(Statement statement, String document);
}
