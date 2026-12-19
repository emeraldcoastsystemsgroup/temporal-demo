/*
 * Wrapper 1 of 2: each existing API call becomes an activity. `pipeline/activities.py` in Java.
 *
 * An activity is one step Temporal can retry on its own. The wrapper is a method of the `Activities` interface with
 * one line that calls your existing method.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package pipeline;

import java.util.Map;

/** What a Java worker on the five-steps task queue runs for each step. */
public final class ActivitiesImpl implements Activities {
  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  @Override
  public Map<String, Object> step1(Map<String, Object> data) {
    return Processes.step1(data);
  }

  @Override
  public Map<String, Object> step2(Map<String, Object> data) {
    return Processes.step2(data);
  }

  @Override
  public Map<String, Object> step3(Map<String, Object> data) {
    return Processes.step3(data);
  }

  @Override
  public Map<String, Object> step4(Map<String, Object> data) {
    return Processes.step4(data);
  }

  @Override
  public Map<String, Object> step5(Map<String, Object> data) {
    return Processes.step5(data);
  }
}
