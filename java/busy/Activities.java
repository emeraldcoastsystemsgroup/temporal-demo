/*
 * The names of the busy queues' steps: the activities of `busy/workflow.py`, under the names Python gives them.
 *
 * Each kind of work has its own worker, and a worker has only the step of its kind, as in Python. So there are two
 * interfaces here, one for each kind; `ActivitiesImpl` holds what a Java worker runs for each.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package busy;

import busy.Shared.Job;
import busy.Shared.Quote;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

/** The steps of the two kinds of work. */
public final class Activities {
  private Activities() {}

  /** The step of a worker for jobs. */
  @ActivityInterface
  public interface Jobs {
    /**
     * Do one job.
     *
     * @param job The job.
     * @return Whose job was done.
     */
    @ActivityMethod(name = "do_job")
    String doJob(Job job);
  }

  /** The step of a worker for prices. */
  @ActivityInterface
  public interface Quotes {
    /**
     * Ask the partner for a price. It fails when the partner has too many requests, and the failure says when to
     * come back.
     *
     * @param quote What to ask for.
     * @return The price.
     */
    @ActivityMethod(name = "ask_partner")
    double askPartner(Quote quote);
  }
}
