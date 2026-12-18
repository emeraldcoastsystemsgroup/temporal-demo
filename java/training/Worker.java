/*
 * A worker for the training workflow in Java, beside the Python workers. `training/worker.py` in Java, without the
 * steps.
 *
 * It runs the workflow and no step that trains: those are on the Python workers (`python -m training.worker`, and
 * with `--gpu` for a language model), on the task queue `training`.
 *
 *     ./bin/java training.Worker
 *
 * Ctrl-C kills it at once, like a crash; SIGTERM drains it gracefully (see `blocks.Runner`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package training;

import blocks.Runner;

/** The program that runs the worker until it is stopped. */
public final class Worker {
  private Worker() {}

  /**
   * Run a worker for training runs until stopped.
   *
   * @param line The command line: --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Runner.run(
        Runner.options("Run a training worker.", Shared.TASK_QUEUE, "tr1").parse(line),
        worker -> worker.registerWorkflowImplementationTypes(TrainingWorkflowImpl.class));
  }
}
