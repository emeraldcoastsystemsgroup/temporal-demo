/*
 * `Runner.run()`: the one way every Java worker in this project starts, polls and stops. `blocks/runner.py` in Java.
 *
 * Two ways to stop a worker, on purpose:
 *
 *   Ctrl-C (SIGINT) pulls the plug: the process exits at once and tells the service nothing, so you can watch what a
 *   crash does. The step it was running is retried elsewhere once its heartbeats stop.
 *
 *   SIGTERM shuts down gracefully, the way Kubernetes, ECS or systemd stop a service: the worker stops taking new
 *   work and gives running steps up to `--grace` seconds to finish.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import io.temporal.client.WorkflowClient;
import io.temporal.common.converter.DataConverter;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;
import io.temporal.worker.WorkerFactoryOptions;
import io.temporal.worker.WorkerOptions;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Starts a worker, and stops it the two ways. */
public final class Runner {
  /**
   * How long a workflow's next decision waits for the worker that has it cached before any worker may take it.
   *
   * <p>A worker keeps the workflows it ran in memory and asks for their next decisions on its own "sticky" queue,
   * which saves replaying the history each time. If it dies, that work waits this long, then any worker takes it and
   * replays the history. The SDK's default is 5 s.
   */
  public static final Duration STICKY_TIMEOUT = Duration.ofSeconds(3);

  /** What a language adds to a task queue's name, so the workers of two languages never share a queue. */
  public static final String LANGUAGE = "-java";

  private Runner() {}

  /**
   * Make the options every worker takes: --name, --slots, --grace and --queue.
   *
   * @param description What the worker does, for {@code --help}.
   * @param taskQueue The queue the worker takes work from when {@code --queue} is not given.
   * @return The options, to which a worker can add its own before it reads the command line.
   */
  public static Args options(String description, String taskQueue) {
    return options(description, taskQueue, "w1");
  }

  /**
   * Make the same options for a worker with a name of its own, as {@code worker_parser(description, default_name)}
   * does.
   *
   * @param description What the worker does, for {@code --help}.
   * @param taskQueue The queue the worker takes work from when {@code --queue} is not given.
   * @param name The worker's name when {@code --name} is not given.
   * @return The options, to which a worker can add its own before it reads the command line.
   */
  public static Args options(String description, String taskQueue, String name) {
    return new Args(description)
        .option("--name", name, "a label for this worker, shown in the UIs")
        .option("--slots", "5", "how many activities it runs at once")
        .option("--grace", "30", "seconds running steps get after SIGTERM")
        .option("--queue", taskQueue, "the task queue it takes work from");
  }

  /**
   * Connect, poll the task queue until Ctrl-C (hard kill) or SIGTERM (graceful drain), then return.
   *
   * @param args The options from {@code options}, read from the command line.
   * @param register Gives the worker its workflow classes and its steps.
   */
  public static void run(Args args, Consumer<Worker> register) {
    run(args, Connect.converter(), register);
  }

  /**
   * Do the same with another converter, for example one that encrypts payloads.
   *
   * @param args The options from {@code options}, read from the command line.
   * @param converter How values travel.
   * @param register Gives the worker its workflow classes and its steps.
   */
  public static void run(Args args, DataConverter converter, Consumer<Worker> register) {
    run(args, new With().converter(converter), register);
  }

  /** What one worker sets apart from the others: its converter, its queue, and settings of the SDK. */
  public static final class With {
    private DataConverter converter = Connect.converter();
    private String queue;
    private Consumer<WorkerOptions.Builder> worker = builder -> {};
    private Consumer<WorkerFactoryOptions.Builder> factory = builder -> {};

    /**
     * Start from what every worker has: the plain converter, the queue of its command line, and the SDK's own settings.
     */
    public With() {}

    /**
     * Send values another way, for example encrypted.
     *
     * @param converter How values travel.
     * @return This, to go on with.
     */
    public With converter(DataConverter converter) {
      this.converter = converter;
      return this;
    }

    /**
     * Name the task queue for a worker whose queue depends on another option, such as {@code --part} or
     * {@code --program}.
     *
     * @param queue The queue to take work from when {@code --queue} is not given.
     * @return This, to go on with.
     */
    public With queue(String queue) {
      this.queue = queue;
      return this;
    }

    /**
     * Set more on the worker, for example which version of the code it runs ({@code setDeploymentOptions}).
     *
     * @param worker Receives the worker's settings after this class has made its own.
     * @return This, to go on with.
     */
    public With worker(Consumer<WorkerOptions.Builder> worker) {
      this.worker = worker;
      return this;
    }

    /**
     * Set more on what the worker is made by, for example interceptors ({@code setWorkerInterceptors}).
     *
     * @param factory Receives the settings of the worker's factory.
     * @return This, to go on with.
     */
    public With factory(Consumer<WorkerFactoryOptions.Builder> factory) {
      this.factory = factory;
      return this;
    }
  }

  /**
   * Do the same for a worker with settings of its own.
   *
   * @param args The options from {@code options}, read from the command line.
   * @param with What this worker sets apart.
   * @param register Gives the worker its workflow classes and its steps.
   */
  public static void run(Args args, With with, Consumer<Worker> register) {
    String name = args.text("--name");
    String taskQueue = with.queue != null && !args.given("--queue") ? with.queue : args.text("--queue");
    int slots = args.whole("--slots");
    double grace = args.number("--grace");

    CountDownLatch stop = new CountDownLatch(1);
    onSignal("INT", Runner::pullThePlug);
    onSignal("TERM", stop::countDown);

    // The identity is the label the Web UI and `bin/temporal task-queue describe` show for this poller.
    WorkflowClient client = Connect.connect(with.converter, name + "@" + host());
    WorkerFactoryOptions.Builder factoryOptions = WorkerFactoryOptions.newBuilder();
    with.factory.accept(factoryOptions);
    WorkerFactory factory = WorkerFactory.newInstance(client, factoryOptions.build());
    WorkerOptions.Builder options =
        WorkerOptions.newBuilder()
            .setMaxConcurrentActivityExecutionSize(slots)
            .setStickyQueueScheduleToStartTimeout(STICKY_TIMEOUT);
    with.worker.accept(options);
    register.accept(factory.newWorker(taskQueue, options.build()));
    factory.start();
    System.out.println(
        "worker " + name + " polling task queue '" + taskQueue + "' on " + Connect.address(client)
            + " (namespace " + client.getOptions().getNamespace() + "), " + slots
            + " activities at a time. Ctrl-C kills it; SIGTERM drains it.");

    try {
      stop.await();
      System.out.println(
          "worker " + name + ": SIGTERM, finishing running steps (up to " + Numbers.general(grace) + " s)");
      // Takes no new work. A running step goes on, and `Work.heartbeat` keeps it alive for the service.
      factory.shutdown();
      factory.awaitTermination(Math.round(grace * 1000), TimeUnit.MILLISECONDS);
      if (!factory.isTerminated()) {
        factory.shutdownNow(); // the grace is over: interrupt what still runs
        factory.awaitTermination(5, TimeUnit.SECONDS);
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    }
    client.getWorkflowServiceStubs().shutdownNow();
    System.out.println("worker " + name + " stopped cleanly");
    System.out.flush();
    // The SDK's own threads would keep the program alive.
    Runtime.getRuntime().halt(0);
  }

  /** Exit immediately, like a crash or a power cut: no goodbye to the service, no finishing steps. */
  private static void pullThePlug() {
    System.out.println("\nworker killed (no goodbye sent to Temporal)");
    System.out.flush();
    Runtime.getRuntime().halt(130);
  }

  private static String host() {
    try {
      return InetAddress.getLocalHost().getHostName();
    } catch (UnknownHostException unknown) {
      return "localhost";
    }
  }

  /**
   * Do something when the program gets a signal.
   *
   * <p>Java has no public way to take a signal. The class that does it, {@code sun.misc.Signal}, is in every Java from
   * 8
   * on, but a program built for Java 8 by a newer compiler may not name it, so it is looked up when the program runs.
   */
  private static void onSignal(String signal, Runnable action) {
    try {
      Class<?> kind = Class.forName("sun.misc.Signal");
      Class<?> handler = Class.forName("sun.misc.SignalHandler");
      InvocationHandler call =
          (proxy, method, arguments) -> {
            if (method.getName().equals("handle")) {
              action.run();
              return null;
            }
            // equals, hashCode and toString of the handler itself
            return method.getName().equals("equals")
                ? (Object) (proxy == arguments[0])
                : method.getName().equals("hashCode") ? (Object) System.identityHashCode(proxy) : "signal " + signal;
          };
      Object handles = Proxy.newProxyInstance(handler.getClassLoader(), new Class<?>[] {handler}, call);
      Object named = kind.getConstructor(String.class).newInstance(signal);
      kind.getMethod("handle", kind, handler).invoke(null, named, handles);
    } catch (ReflectiveOperationException | RuntimeException unavailable) {
      System.err.println("this Java cannot take SIG" + signal + ": " + unavailable);
    }
  }
}
