/*
 * The workers of the busy queues. `busy/worker.py` in Java.
 *
 *     ./bin/java busy.Worker --part jobs       the jobs of the customers, on `busy-jobs-java`
 *     ./bin/java busy.Worker --part quotes     the prices from the partner, on `busy-quotes-java`
 *
 * Ctrl-C kills it at once, like a crash; SIGTERM drains it gracefully (see `blocks.Runner`).
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package busy;

import blocks.Args;
import blocks.Runner;

/** The program that runs a worker for one of the two kinds of work. */
public final class Worker {
  private Worker() {}

  /**
   * Run a worker until stopped.
   *
   * @param line The command line: --part, and --name, --slots, --grace and --queue.
   */
  public static void main(String[] line) {
    Args args =
        Runner.options("Run a worker for a busy queue.", null, "q1")
            .option("--part", "jobs", "the kind of work to do: jobs or quotes")
            .parse(line);
    String part = args.text("--part");
    if (!Shared.QUEUES.containsKey(part)) {
      System.err.println("error: argument --part: invalid choice: '" + part + "' (choose from 'jobs', 'quotes')");
      System.exit(2);
    }
    Runner.run(
        args,
        new Runner.With().queue(Shared.QUEUES.get(part)),
        worker -> {
          // Each kind of work has its own workflow and its own step, and a worker has those of its kind only.
          if (part.equals("jobs")) {
            worker.registerWorkflowImplementationTypes(JobWorkflowImpl.class);
            worker.registerActivitiesImplementations(new ActivitiesImpl.Jobs());
          } else {
            worker.registerWorkflowImplementationTypes(QuoteWorkflowImpl.class);
            worker.registerActivitiesImplementations(new ActivitiesImpl.Quotes());
          }
        });
  }
}
