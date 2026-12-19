/*
 * The connection to Temporal, and how values travel on it: `connect()` of `tour/shared.py` in Java.
 *
 * With no settings this reaches the local cluster (localhost:7233, namespace "default"). The same code reaches
 * Temporal Cloud when TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE and TEMPORAL_API_KEY are set, or a TEMPORAL_PROFILE in a
 * temporal.toml file: the SDK's environment configuration reads them, as it does for Python.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.SerializationFeature;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowClientOptions;
import io.temporal.common.converter.DataConverter;
import io.temporal.common.converter.DefaultDataConverter;
import io.temporal.common.converter.JacksonJsonPayloadConverter;
import io.temporal.envconfig.ClientConfigProfile;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;

/** One way to connect for every Java program of the demo. */
public final class Connect {
  /** The local cluster's frontend, used when no TEMPORAL_ADDRESS is set. */
  public static final String DEFAULT_ADDRESS = "localhost:7233";

  /** Temporal's own Web UI for the local cluster. */
  public static final String WEB_UI = "http://localhost:8233";

  /** How long to wait for the Temporal Service to answer before giving up. */
  private static final Duration PATIENCE = Duration.ofSeconds(10);

  static {
    quietLogs();
  }

  private Connect() {}

  /**
   * Make the converter every Java worker and client of the demo uses.
   *
   * <p>A Java field is named {@code orderId} and travels as {@code order_id}, the name the Python dataclass has. So
   * the same
   * JSON is in the history whichever language wrote it, and either language reads it.
   *
   * @return The converter.
   */
  public static DataConverter converter() {
    ObjectMapper mapper = JacksonJsonPayloadConverter.newDefaultObjectMapper();
    mapper.setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    // Python's converter writes the names of an object in order of the alphabet. The same order here makes the two
    // languages write the same bytes for the same value, so a payload reads the same in the Web UI whoever wrote it.
    mapper.configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);
    mapper.setConfig(mapper.getSerializationConfig().with(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY));
    return DefaultDataConverter.newDefaultInstance()
        .withPayloadConverterOverrides(new JacksonJsonPayloadConverter(mapper));
  }

  /**
   * Connect a client to Temporal.
   *
   * @return The connection.
   */
  public static WorkflowClient connect() {
    return connect(converter(), null);
  }

  /**
   * Connect a client to Temporal with another converter, for example one that encrypts payloads.
   *
   * @param converter How values travel.
   * @param identity The name the Web UI shows for this program. Null leaves the SDK's own.
   * @return The connection.
   */
  public static WorkflowClient connect(DataConverter converter, String identity) {
    ClientConfigProfile profile;
    try {
      profile = ClientConfigProfile.load();
    } catch (IOException unreadable) {
      throw new UncheckedIOException(unreadable);
    }
    if (profile.getAddress() == null || profile.getAddress().isEmpty()) {
      profile = profile.toBuilder().setAddress(DEFAULT_ADDRESS).build();
    }
    WorkflowServiceStubsOptions service = profile.toWorkflowServiceStubsOptions();
    WorkflowClientOptions.Builder options =
        WorkflowClientOptions.newBuilder(profile.toWorkflowClientOptions()).setDataConverter(converter);
    if (identity != null) {
      options.setIdentity(identity);
    }
    WorkflowServiceStubs stubs = WorkflowServiceStubs.newConnectedServiceStubs(service, PATIENCE);
    return WorkflowClient.newInstance(stubs, options.build());
  }

  /**
   * Return the address of the Temporal Service a client is connected to.
   *
   * @param client The connection.
   * @return The address, for example {@code localhost:7233}.
   */
  public static String address(WorkflowClient client) {
    return client.getWorkflowServiceStubs().getOptions().getTarget();
  }

  /**
   * Return the address of the Web UI's page for one workflow.
   *
   * @param namespace The namespace the workflow is in.
   * @param workflowId The workflow's id.
   * @return The page's address.
   */
  public static String workflowUrl(String namespace, String workflowId) {
    return WEB_UI + "/namespaces/" + namespace + "/workflows/" + workflowId;
  }

  /**
   * Keep the console readable: warnings and errors only, and no stack trace each time a step fails. The Web UI shows
   * the same failure with its stack trace. A {@code -Dorg.slf4j.simpleLogger...} option on the command line wins.
   *
   * <p>Two of the SDK's warnings, which Python's worker does not give, are cut to errors: a worker that stops while a
   * workflow waits drops that workflow from its memory and logs the cancelled wait with its stack trace (the workflow
   * goes on elsewhere), and the test server takes no heartbeats of a worker's own, a feature the demo does not use.
   */
  private static void quietLogs() {
    quiet("org.slf4j.simpleLogger.defaultLogLevel", "warn");
    quiet("org.slf4j.simpleLogger.log.io.temporal.internal.activity", "off");
    quiet("org.slf4j.simpleLogger.log.io.temporal.internal.sync.DeterministicRunnerImpl", "error");
    quiet("org.slf4j.simpleLogger.log.io.temporal.internal.worker.HeartbeatManager", "error");
    quiet("org.slf4j.simpleLogger.showThreadName", "false");
    quiet("org.slf4j.simpleLogger.showShortLogName", "true");
  }

  private static void quiet(String name, String value) {
    if (System.getProperty(name) == null) {
      System.setProperty(name, value);
    }
  }
}
