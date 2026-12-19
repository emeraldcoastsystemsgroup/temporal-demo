/*
 * Create and remove the report's schedule. `reports/schedule.py` in Java.
 *
 *     ./bin/java reports.Schedule create                 every night at 02:00 America/Chicago time
 *     ./bin/java reports.Schedule create --every 10      every 10 seconds, for a demonstration
 *     ./bin/java reports.Schedule delete
 *     ./bin/java reports.Schedule create --show          print what `create` would make, and make nothing
 *
 * The schedule made here starts its reports on the Java workers' task queue, and its name is Python's with `-java`
 * at its end, so the schedules of the two languages can exist at once.
 *
 * Pause, trigger and backfill are calls on the schedule's handle, or `bin/temporal schedule toggle|trigger|backfill`.
 *
 * Python has no `--show`: its tests read what `define` returns. The option gives a test the same look at the Java
 * schedule without a Temporal Service, which the SDK's test server cannot be for a schedule.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package reports;

import blocks.Args;
import blocks.Connect;
import blocks.Policy;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.temporal.api.enums.v1.ScheduleOverlapPolicy;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.schedules.ScheduleActionStartWorkflow;
import io.temporal.client.schedules.ScheduleAlreadyRunningException;
import io.temporal.client.schedules.ScheduleCalendarSpec;
import io.temporal.client.schedules.ScheduleClient;
import io.temporal.client.schedules.ScheduleClientOptions;
import io.temporal.client.schedules.ScheduleHandle;
import io.temporal.client.schedules.ScheduleIntervalSpec;
import io.temporal.client.schedules.ScheduleOptions;
import io.temporal.client.schedules.SchedulePolicy;
import io.temporal.client.schedules.ScheduleRange;
import io.temporal.client.schedules.ScheduleSpec;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import reports.Shared.ReportRequest;

/** The program that creates or deletes the schedule, and what it is made of. */
public final class Schedule {
  /** The hour of the night at which the report runs. */
  private static final int HOUR = 2;

  /** The time zone that hour is read in. */
  private static final String TIME_ZONE = "America/Chicago";

  private static final List<String> STEPS = Arrays.asList("create", "delete");

  private Schedule() {}

  /**
   * Describe the schedule: every night at 02:00 America/Chicago time, or every few seconds.
   *
   * <p>If one run is still going when the next is due, the next is skipped. After an outage, runs missed in the last
   * hour are made up and older ones are not. Both are choices cron does not offer.
   *
   * @param everySeconds The interval. Without one (null, or zero) the report runs every night at 02:00
   *     America/Chicago time.
   * @return The schedule, for {@code ScheduleClient.createSchedule}.
   */
  public static io.temporal.client.schedules.Schedule define(Double everySeconds) {
    ScheduleSpec spec;
    if (everySeconds != null && everySeconds != 0) {
      ScheduleIntervalSpec interval = new ScheduleIntervalSpec(Policy.seconds(everySeconds));
      spec = ScheduleSpec.newBuilder().setIntervals(Collections.singletonList(interval)).build();
    } else {
      ScheduleCalendarSpec nightly =
          ScheduleCalendarSpec.newBuilder().setHour(Collections.singletonList(new ScheduleRange(HOUR))).build();
      spec =
          ScheduleSpec.newBuilder()
              .setCalendars(Collections.singletonList(nightly))
              .setTimeZoneName(TIME_ZONE)
              .build();
    }
    WorkflowOptions run =
        WorkflowOptions.newBuilder().setWorkflowId(Shared.WORKFLOW_ID).setTaskQueue(Shared.TASK_QUEUE).build();
    return io.temporal.client.schedules.Schedule.newBuilder()
        .setAction(
            ScheduleActionStartWorkflow.newBuilder()
                .setWorkflowType(ReportWorkflow.class)
                .setArguments(new ReportRequest("Orders to date"))
                .setOptions(run)
                .build())
        .setSpec(spec)
        .setPolicy(
            SchedulePolicy.newBuilder()
                .setOverlap(ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_SKIP)
                .setCatchupWindow(Duration.ofHours(1))
                .build())
        .build();
  }

  /**
   * Say in plain values what a schedule is, so that it can be read without a Temporal Service.
   *
   * @param schedule A schedule, from {@code define}.
   * @return When it runs, what happens to a run that is late or would overlap one that is still going, and which
   *     workflow it starts, under which id, on which task queue and with what input.
   */
  public static Map<String, Object> describe(io.temporal.client.schedules.Schedule schedule) {
    ScheduleSpec spec = schedule.getSpec();
    List<Object> calendars = new ArrayList<>();
    for (ScheduleCalendarSpec calendar : orNone(spec.getCalendars())) {
      Map<String, Object> times = new LinkedHashMap<>();
      times.put("second", ranges(calendar.getSeconds()));
      times.put("minute", ranges(calendar.getMinutes()));
      times.put("hour", ranges(calendar.getHour()));
      times.put("day_of_month", ranges(calendar.getDayOfMonth()));
      times.put("month", ranges(calendar.getMonth()));
      times.put("year", ranges(calendar.getYear()));
      times.put("day_of_week", ranges(calendar.getDayOfWeek()));
      calendars.add(times);
    }
    List<Object> intervals = new ArrayList<>();
    for (ScheduleIntervalSpec interval : orNone(spec.getIntervals())) {
      Map<String, Object> pace = new LinkedHashMap<>();
      pace.put("every", seconds(interval.getEvery()));
      pace.put("offset", seconds(interval.getOffset()));
      intervals.add(pace);
    }
    ScheduleActionStartWorkflow start = (ScheduleActionStartWorkflow) schedule.getAction();
    ReportRequest request = start.getArguments().get(0, ReportRequest.class);
    Map<String, Object> said = new LinkedHashMap<>();
    said.put("calendars", calendars);
    said.put("intervals", intervals);
    said.put("time_zone", spec.getTimeZoneName());
    said.put("overlap", schedule.getPolicy().getOverlap().name().replace("SCHEDULE_OVERLAP_POLICY_", ""));
    said.put("catchup_window", seconds(schedule.getPolicy().getCatchupWindow()));
    said.put("pause_on_failure", schedule.getPolicy().isPauseOnFailure());
    said.put("workflow", start.getWorkflowType());
    said.put("id", start.getOptions().getWorkflowId());
    said.put("task_queue", start.getOptions().getTaskQueue());
    try {
      // The input as it travels: the JSON that the demo's converter makes of it.
      byte[] sent = Connect.converter().toPayload(request).get().getData().toByteArray();
      said.put("input", Collections.singletonList(new ObjectMapper().readTree(sent)));
    } catch (IOException unreadable) {
      throw new UncheckedIOException(unreadable);
    }
    return said;
  }

  /** Read a list that is null when it was not set. */
  private static <T> List<T> orNone(List<T> list) {
    return list == null ? Collections.<T>emptyList() : list;
  }

  /** Say what ranges of a calendar are: for each its start, its end and its step, as they were given. */
  private static List<Object> ranges(List<ScheduleRange> ranges) {
    List<Object> said = new ArrayList<>();
    for (ScheduleRange range : orNone(ranges)) {
      said.add(Arrays.asList(range.getStart(), range.getEnd(), range.getStep()));
    }
    return said;
  }

  /** Read a length of time in seconds. One that was not set is no time. */
  private static double seconds(Duration length) {
    return length == null ? 0.0 : length.toMillis() / 1000.0;
  }

  /**
   * Create the schedule, replacing one that is already there.
   *
   * @param client The connection to Temporal.
   * @param everySeconds The interval. Without one, the report runs every night at 02:00 America/Chicago time.
   * @return The schedule's handle.
   */
  public static ScheduleHandle create(WorkflowClient client, Double everySeconds) {
    ScheduleClient schedules = schedules(client);
    ScheduleOptions options = ScheduleOptions.newBuilder().build();
    try {
      return schedules.createSchedule(Shared.SCHEDULE_ID, define(everySeconds), options);
    } catch (ScheduleAlreadyRunningException there) {
      delete(client);
      return schedules.createSchedule(Shared.SCHEDULE_ID, define(everySeconds), options);
    }
  }

  /**
   * Remove the schedule if it exists. Reports already started finish.
   *
   * @param client The connection to Temporal.
   */
  public static void delete(WorkflowClient client) {
    try {
      schedules(client).getHandle(Shared.SCHEDULE_ID).delete();
    } catch (RuntimeException error) {
      if (!notFound(error)) {
        throw error;
      }
    }
  }

  /** Make the client for schedules that goes with a connection: the same namespace and the same converter. */
  private static ScheduleClient schedules(WorkflowClient client) {
    ScheduleClientOptions options =
        ScheduleClientOptions.newBuilder()
            .setNamespace(client.getOptions().getNamespace())
            .setDataConverter(client.getOptions().getDataConverter())
            .build();
    return ScheduleClient.newInstance(client.getWorkflowServiceStubs(), options);
  }

  /** Say whether an error is the service's answer that there is no such schedule. */
  private static boolean notFound(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      boolean answered = cause instanceof StatusRuntimeException;
      if (answered && ((StatusRuntimeException) cause).getStatus().getCode() == Status.Code.NOT_FOUND) {
        return true;
      }
    }
    return false;
  }

  /**
   * Create or delete the schedule from the command line.
   *
   * @param line The command line: {@code create} or {@code delete}, {@code --every} with the seconds between runs, and
   * {@code --show} to
   *     print what {@code create} would make in place of making it.
   */
  public static void main(String[] line) {
    List<String> steps = new ArrayList<>();
    List<String> options = new ArrayList<>();
    for (int at = 0; at < line.length; at++) {
      if (!line[at].startsWith("-")) {
        steps.add(line[at]);
        continue;
      }
      options.add(line[at]);
      if (line[at].equals("--every") && at + 1 < line.length) {
        options.add(line[++at]);
      }
    }
    Args args =
        new Args("Manage the report's schedule.\n\npositional arguments:\n  {create,delete}")
            .option("--every", null, "seconds between runs; default: nightly at 02:00 America/Chicago time")
            .flag("--show", "with create: print the schedule as JSON, and make nothing")
            .parse(options.toArray(new String[0]));
    if (steps.isEmpty()) {
      refuse("the following arguments are required: step");
    }
    String step = steps.get(0);
    if (!STEPS.contains(step)) {
      refuse("argument step: invalid choice: '" + step + "' (choose from 'create', 'delete')");
    }
    if (steps.size() > 1) {
      refuse("unrecognized arguments: " + String.join(" ", steps.subList(1, steps.size())));
    }
    Double every = args.given("--every") ? args.number("--every") : null;
    if (args.given("--show")) {
      if (!step.equals("create")) {
        refuse("argument --show: only with create");
      }
      Map<String, Object> shown = new LinkedHashMap<>();
      shown.put("schedule", Shared.SCHEDULE_ID);
      shown.putAll(describe(define(every)));
      try {
        System.out.println(new ObjectMapper().writeValueAsString(shown));
      } catch (IOException unwritable) {
        throw new UncheckedIOException(unwritable);
      }
      return;
    }

    WorkflowClient client = Connect.connect();
    if (step.equals("create")) {
      create(client, every);
    } else {
      delete(client);
    }
    System.out.println(Shared.SCHEDULE_ID + ": " + step + "d");
    System.exit(0);
  }

  /** Say what is wrong with the command line and end the program with status 2, as {@code argparse} does. */
  private static void refuse(String why) {
    System.err.println("error: " + why);
    System.exit(2);
  }
}
