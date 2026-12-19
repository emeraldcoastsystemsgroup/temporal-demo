/*
 * Check every month whether another model would do the agent's work as well and faster, and make it the default.
 * The values and the program of `agent/tune.py` in Java; `CheckModelsWorkflow` is the workflow.
 *
 *     ./bin/java agent.Tune on        from now on, on the first of every month at 03:00 America/Chicago time
 *     ./bin/java agent.Tune off
 *     ./bin/java agent.Tune now       check once, now
 *
 * The check uses the models on this computer, which cost nothing, or the ones that `AGENT_CHECK_MODELS` in `.env`
 * names. A Temporal Schedule starts it, so nothing has to run for a month to wait for the next one, and a check that
 * the computer slept through is made up for within a week.
 *
 * The schedule made here starts its checks on the Java workers' task queue. Its name and the ids of its checks are
 * Python's with `-java` at their end, so the schedules of the two languages can exist at once. Both checks write the
 * same default, which is one file.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import blocks.Args;
import blocks.Connect;
import blocks.Runner;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.temporal.api.enums.v1.ScheduleOverlapPolicy;
import io.temporal.api.enums.v1.WorkflowIdConflictPolicy;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.client.schedules.Schedule;
import io.temporal.client.schedules.ScheduleActionStartWorkflow;
import io.temporal.client.schedules.ScheduleAlreadyRunningException;
import io.temporal.client.schedules.ScheduleCalendarSpec;
import io.temporal.client.schedules.ScheduleClient;
import io.temporal.client.schedules.ScheduleClientOptions;
import io.temporal.client.schedules.ScheduleOptions;
import io.temporal.client.schedules.SchedulePolicy;
import io.temporal.client.schedules.ScheduleRange;
import io.temporal.client.schedules.ScheduleSpec;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** The program that switches the monthly check on or off, and the values the check takes and returns. */
public final class Tune {
  /** The schedule's name. */
  public static final String SCHEDULE_ID = "agent-model-check" + Runner.LANGUAGE;

  /** The id of the workflows it starts. The schedule adds the time. */
  public static final String CHECK_ID = "model-check" + Runner.LANGUAGE;

  /** How many recorded turns a check uses. */
  public static final int MOST_TURNS = 10;

  /** How often each model gets each of them. */
  public static final int TIMES = 3;

  /** The time zone the schedule's hour is read in. */
  public static final String TIME_ZONE = "America/Chicago";

  private static final List<String> STEPS = Arrays.asList("on", "off", "now");

  private Tune() {}

  /** How thorough a check is. */
  public static final class CheckRequest {
    /** How many recorded turns it uses. */
    public int mostTurns = MOST_TURNS;

    /** How often each model gets each of them. */
    public int times = TIMES;

    /** Make a check as thorough as the monthly one. */
    public CheckRequest() {}

    /**
     * Say how thorough to be.
     *
     * @param mostTurns How many recorded turns to use.
     * @param times How often each model gets each of them.
     */
    public CheckRequest(int mostTurns, int times) {
      this.mostTurns = mostTurns;
      this.times = times;
    }
  }

  /** What a check decided. */
  public static final class CheckReport {
    /** The default after the check. */
    public String model = "";

    /** Whether the check changed it. */
    public boolean changed;

    /** How many recorded turns the models were compared on. */
    public int turns;

    /** The decision about each of the other models. */
    public List<String> why = new ArrayList<>();

    /** Make an empty one, for its fields to be filled. */
    public CheckReport() {}
  }

  /**
   * Describe the schedule: the first of every month at 03:00 America/Chicago time.
   *
   * @return The schedule, for {@code ScheduleClient.createSchedule}.
   */
  public static Schedule define() {
    ScheduleCalendarSpec first =
        ScheduleCalendarSpec.newBuilder()
            .setDayOfMonth(Collections.singletonList(new ScheduleRange(1)))
            .setHour(Collections.singletonList(new ScheduleRange(3)))
            .build();
    WorkflowOptions run = WorkflowOptions.newBuilder().setWorkflowId(CHECK_ID).setTaskQueue(Shared.TASK_QUEUE).build();
    return Schedule.newBuilder()
        .setAction(
            ScheduleActionStartWorkflow.newBuilder()
                .setWorkflowType(CheckModelsWorkflow.class)
                .setArguments(new CheckRequest())
                .setOptions(run)
                .build())
        .setSpec(
            ScheduleSpec.newBuilder()
                .setCalendars(Collections.singletonList(first))
                .setTimeZoneName(TIME_ZONE)
                .build())
        .setPolicy(
            SchedulePolicy.newBuilder()
                .setOverlap(ScheduleOverlapPolicy.SCHEDULE_OVERLAP_POLICY_SKIP)
                .setCatchupWindow(Duration.ofDays(7))
                .build())
        .build();
  }

  /**
   * Switch the monthly check on or off.
   *
   * @param client The connection to Temporal.
   * @param on Whether it should be on.
   */
  public static void change(WorkflowClient client, boolean on) {
    ScheduleClient schedules = schedules(client);
    if (on) {
      try {
        schedules.createSchedule(SCHEDULE_ID, define(), ScheduleOptions.newBuilder().build());
      } catch (ScheduleAlreadyRunningException there) {
        schedules.getHandle(SCHEDULE_ID).unpause();
      }
      return;
    }
    try {
      schedules.getHandle(SCHEDULE_ID).delete();
    } catch (RuntimeException error) {
      if (!notFound(error)) {
        throw error;
      }
    }
  }

  /**
   * Start a check now, whether or not the schedule is on. One at a time: a second request joins the first.
   *
   * @param client The connection to Temporal.
   * @param request How thorough to be.
   * @param taskQueue The queue it is started on: {@code Shared.TASK_QUEUE} for Java's workers.
   * @return The started workflow.
   */
  public static CheckModelsWorkflow checkNow(WorkflowClient client, CheckRequest request, String taskQueue) {
    WorkflowOptions options =
        WorkflowOptions.newBuilder()
            .setWorkflowId(CHECK_ID + "-now")
            .setTaskQueue(taskQueue)
            .setWorkflowIdConflictPolicy(WorkflowIdConflictPolicy.WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING)
            .build();
    CheckModelsWorkflow check = client.newWorkflowStub(CheckModelsWorkflow.class, options);
    WorkflowClient.start(check::run, request);
    return check;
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
   * Switch the monthly check on or off, or check once, from the command line.
   *
   * @param line The command line: {@code on}, {@code off} or {@code now}, and {@code --queue} for a check that is made
   * now.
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
      if (line[at].equals("--queue") && at + 1 < line.length) {
        options.add(line[++at]);
      }
    }
    Args args =
        new Args("Choose the agent's default model by its record.\n\npositional arguments:\n  {on,off,now}")
            .option("--queue", Shared.TASK_QUEUE, "for now: the task queue; " + Shared.PYTHON_TASK_QUEUE
                + " is Python's")
            .parse(options.toArray(new String[0]));
    if (steps.isEmpty()) {
      refuse("the following arguments are required: step");
    }
    String step = steps.get(0);
    if (!STEPS.contains(step)) {
      refuse("argument step: invalid choice: '" + step + "' (choose from 'on', 'off', 'now')");
    }
    if (steps.size() > 1) {
      refuse("unrecognized arguments: " + String.join(" ", steps.subList(1, steps.size())));
    }
    WorkflowClient client = Connect.connect();
    if (step.equals("now")) {
      CheckModelsWorkflow check = checkNow(client, new CheckRequest(), args.text("--queue"));
      CheckReport report = WorkflowStub.fromTyped(check).getResult(CheckReport.class);
      System.out.println("default: " + report.model);
      for (String why : report.why) {
        System.out.println(why);
      }
      System.exit(0);
    }
    change(client, step.equals("on"));
    System.out.println(SCHEDULE_ID + ": " + step);
    System.exit(0);
  }

  /** Say what is wrong with the command line and end the program with status 2, as {@code argparse} does. */
  private static void refuse(String why) {
    System.err.println("error: " + why);
    System.exit(2);
  }
}
