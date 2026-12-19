/*
 * The worker that runs one program of the Live code page: `live/worker.py` in Java.
 *
 *     ./bin/java live.Worker --program incident --name inc1
 *
 * It loads that program's class only, so a broken edit in one file does not stop the others. Each program has a task
 * queue of its own: `live-order-java`, `live-release-java`, `live-incident-java`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package live;

import blocks.Args;
import blocks.Runner;
import blocks.Where;
import live.Shared.Program;

/** The program that runs a worker of the Live code page. */
public final class Worker {
  private Worker() {}

  /**
   * Run a worker until stopped.
   *
   * @param line The command line: --program, --name, --slots, --grace and --queue.
   * @throws ClassNotFoundException The program's class is not built.
   */
  public static void main(String[] line) throws ClassNotFoundException {
    Args args =
        Runner.options("Run a worker for the Live code page.", null, "live1")
            .option("--program", "order", "the workflow to run: " + String.join(", ", Shared.PROGRAMS.keySet()))
            .parse(line);
    Program program = Shared.PROGRAMS.get(args.text("--program"));
    if (program == null) {
      String choices = "'" + String.join("', '", Shared.PROGRAMS.keySet()) + "'";
      System.err.println(
          "error: argument --program: invalid choice: '" + args.text("--program") + "' (choose from " + choices + ")");
      System.exit(2);
      return;
    }
    Class<?> workflow = Class.forName("live." + program.workflow + "Impl");
    Runner.run(
        args,
        new Runner.With()
            .queue(program.queue())
            .factory(options -> options.setWorkerInterceptors(new Where.CodeLine())),
        worker -> {
          worker.registerWorkflowImplementationTypes(workflow);
          worker.registerActivitiesImplementations(new tour.ActivitiesImpl(), new StepsImpl());
        });
  }
}
