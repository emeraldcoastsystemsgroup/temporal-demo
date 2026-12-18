/*
 * A worker for the training workflow in Java, beside the Python workers.
 *
 * It runs the workflow and no step that trains: those are on the Python workers (`python -m training.worker`, and
 * with `--gpu` for a language model). TEMPORAL_ADDRESS names the Temporal Service, as for the Python workers, and
 * TRAINING_JAVA_QUEUE the task queue this worker listens on.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package training;

import io.temporal.client.WorkflowClient;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.worker.Worker;
import io.temporal.worker.WorkerFactory;
import java.time.Duration;

/** The program that runs the worker until it is stopped. */
public final class TrainingWorker {
  private TrainingWorker() {}

  /**
   * Connect, register the workflow, and listen.
   *
   * @param arguments Not used.
   */
  public static void main(String[] arguments) {
    String address = setting("TEMPORAL_ADDRESS", "localhost:7233");
    String queue = setting("TRAINING_JAVA_QUEUE", "training-java");
    WorkflowServiceStubsOptions options = WorkflowServiceStubsOptions.newBuilder().setTarget(address).build();
    // Connected before anything is said: a worker that cannot reach the service ends here, with the reason.
    WorkflowServiceStubs service = WorkflowServiceStubs.newConnectedServiceStubs(options, Duration.ofSeconds(10));
    WorkerFactory factory = WorkerFactory.newInstance(WorkflowClient.newInstance(service));
    Worker worker = factory.newWorker(queue);
    worker.registerWorkflowImplementationTypes(TrainingWorkflowImpl.class);
    factory.start();
    System.out.println("worker polling task queue '" + queue + "' on " + address);
  }

  /** Read a variable of the environment, or take what it is when nobody has set it. */
  private static String setting(String name, String otherwise) {
    String value = System.getenv(name);
    return value == null || value.isEmpty() ? otherwise : value;
  }
}
