/*
 * Point this at a program, and every call to one of the program's steps becomes a step in Temporal: `script/attach.py`
 * in Java.
 *
 *     ./bin/java script.Attach script.Release:release                  a worker for the method `release`
 *     ./bin/java script.Attach script.Release:release --start 2.4      run it
 *
 * The program is not changed and does not know this file. It works like Temporal's own recovery. To run step 4, the
 * program runs from its first line; steps 1 to 3 return what was recorded, step 4 is carried out, and at the call to
 * step 5 it is stopped. So a program that is in the middle of a loop when its computer dies goes on in the middle of
 * the loop.
 *
 * How the steps are found is where Java differs from Python. Python's wrapper reads a module, puts itself in the place
 * of each public function, and takes a function's description as its label. A compiled Java class allows neither: its
 * calls to its own methods cannot be taken over without rewriting its bytecode, and its Javadoc is gone. What Java
 * does have is an object that stands in front of an interface (`java.lang.reflect.Proxy`, which is also how the SDK
 * makes a workflow's activity stubs). So this wrapper attaches to a program of this form, and reads the rest from it:
 *
 *   - The steps are the methods of an interface. The method to run is static and takes that interface first:
 *     `static Map<String, Object> release(Steps steps, String version)`. Each call it makes through `steps` is a step.
 *   - A public class nested in the program implements the interface and has a constructor without parameters. A new
 *     object of it carries out the steps of each run, so several runs at once do not get in each other's way.
 *   - A step's label is its method's name in words, and the arguments: `rollItOut("shop-2.4.tar", "eu-west")` is
 *     "Roll it out (shop-2.4.tar, eu-west)". Where the methods are named as the functions of the same program in
 *     Python are described, the steps have the same labels in both languages.
 *
 * A program that gives up throws an exception. One that calls `System.exit` ends the worker with it.
 *
 * The workflow and its one step have the names they have in Python, and a run does not name a program: the worker
 * that carries out the steps is attached to one. So a workflow in either language can ask a worker of the other for
 * its steps, and gets the steps of the program that worker is attached to.
 *
 * The rules are those of a workflow: what the program does between its steps must give the same result each time, and
 * what a step takes and returns must be plain data. Each step receives the results before it, so this is for programs
 * of tens of steps, not thousands.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package script;

import blocks.Args;
import blocks.Cancel;
import blocks.Connect;
import blocks.Numbers;
import blocks.Policy;
import blocks.Runner;
import blocks.Work;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.activity.Activity;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** The wrapper: the workflow, its one step, and the program that runs a worker for them or starts a run. */
public final class Attach {
  /** The task queue the Python wrapper's workers poll. A run started there is carried out by Python. */
  public static final String PYTHON_TASK_QUEUE = "script";

  /** The task queue runs are started on for Java, and this wrapper's workers poll. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /** How long one step of a program may take. A worker that dies is noticed in seconds all the same: it heartbeats. */
  public static final int STEP_SECONDS = 600;

  /** The longest label a step gets, in characters. */
  private static final int LABEL_LENGTH = 100;

  private static final ObjectMapper JSON = new ObjectMapper();

  private Attach() {}

  /** One step that was carried out, and what it returned. */
  public static final class Done {
    /** The step's label. */
    public String step;

    /** What the step returned, as plain data. */
    public Object output;

    /** Make an empty step, for the converter to fill. */
    public Done() {}

    /**
     * Make a step that was carried out.
     *
     * @param step The step's label.
     * @param output What the step returned, as plain data.
     */
    public Done(String step, Object output) {
      this.step = step;
      this.output = output;
    }
  }

  /** Where the program stands: the step just done, and the one it comes to next, or its result at the end. */
  public static final class Progress {
    /** The step that was carried out now, or null when none was. */
    public Done done;

    /** The label of the step the program comes to next. It is empty at the program's end. */
    public String next = "";

    /** What the program returned, at its end. */
    public Object result;

    /** Make an empty progress, for the converter to fill. */
    public Progress() {}

    /**
     * Say where the program stands.
     *
     * @param done The step that was carried out now, or null.
     * @param next The label of the step the program comes to next, or nothing at its end.
     * @param result What the program returned, at its end.
     */
    public Progress(Done done, String next, Object result) {
      this.done = done;
      this.next = next;
      this.result = result;
    }
  }

  /** A program to run: its arguments, and the first step it comes to. */
  public static final class Job {
    /** The arguments of the method that is run, after its steps. */
    public List<Object> arguments = new ArrayList<>();

    /** The label of the first step the program comes to. */
    public String first = "";

    /** Make an empty job, for the converter to fill. */
    public Job() {}

    /**
     * Make a job.
     *
     * @param arguments The arguments of the method that is run, after its steps.
     * @param first The label of the first step the program comes to.
     */
    public Job(List<Object> arguments, String first) {
      this.arguments = arguments;
      this.first = first;
    }
  }

  /** Leaves the program at a step. It is not an {@code Exception}, so the program's own handlers let it through. */
  private static final class Stop extends Error {
    private static final long serialVersionUID = 1L;

    Stop(String step) {
      super(step);
    }
  }

  /** Leaves the program because a step failed: Temporal tries the step again, not the program. */
  private static final class StepError extends Error {
    private static final long serialVersionUID = 1L;

    StepError(Throwable failure) {
      super(failure);
    }
  }

  /** A static method of some class, whose calls to the methods of the interface it takes first are steps. */
  public static final class Script {
    private final String module;
    private final String entry;
    private final Method run;
    private final Class<?> steps;
    private final Constructor<?> maker;
    private final List<String> names;

    /**
     * Read the program and find its steps.
     *
     * @param target What to run, written {@code package.Class:method}.
     * @throws IllegalArgumentException The class is not there, or it is not a program of the form this file's first
     *     comment describes.
     */
    public Script(String target) {
      int colon = target.indexOf(':');
      module = colon < 0 ? target : target.substring(0, colon);
      entry = colon < 0 ? "" : target.substring(colon + 1);
      Class<?> program;
      try {
        program = Class.forName(module);
      } catch (ClassNotFoundException missing) {
        throw new IllegalArgumentException("there is no class " + module, missing);
      }
      run = entry(program);
      steps = run.getParameterTypes()[0];
      maker = maker(program);
      TreeSet<String> found = new TreeSet<>();
      for (Method step : steps.getMethods()) {
        if (!Modifier.isStatic(step.getModifiers())) {
          found.add(step.getName());
        }
      }
      if (found.isEmpty()) {
        throw new IllegalArgumentException(module + " has no steps besides " + entry);
      }
      names = Collections.unmodifiableList(new ArrayList<>(found));
    }

    /** Find the method that is run: public, static, and with an interface as its first parameter. */
    private Method entry(Class<?> program) {
      for (Method method : program.getMethods()) {
        Class<?>[] taken = method.getParameterTypes();
        boolean runs = method.getName().equals(entry) && Modifier.isStatic(method.getModifiers());
        if (runs && taken.length > 0 && taken[0].isInterface()) {
          return method;
        }
      }
      String wanted = "a public static method " + entry + " that takes its steps, an interface, first";
      throw new IllegalArgumentException(module + " has no such method: " + wanted);
    }

    /** Find what makes the object that carries the steps out: a class of the program that implements them. */
    private Constructor<?> maker(Class<?> program) {
      List<Class<?>> candidates = new ArrayList<>(Arrays.asList(program.getClasses()));
      candidates.add(0, program);
      for (Class<?> candidate : candidates) {
        boolean carriesOut = steps.isAssignableFrom(candidate) && !Modifier.isAbstract(candidate.getModifiers());
        if (carriesOut && Modifier.isPublic(candidate.getModifiers())) {
          try {
            return candidate.getConstructor();
          } catch (NoSuchMethodException other) {
            continue; // it is made another way; the next one may do
          }
        }
      }
      String wanted = "a public class that implements " + steps.getSimpleName() + " and is made without parameters";
      throw new IllegalArgumentException(module + " has nothing that carries out its steps: " + wanted);
    }

    /**
     * Name the class the program is.
     *
     * @return The class's name with its package.
     */
    public String module() {
      return module;
    }

    /**
     * Name the steps that were found.
     *
     * @return The names of the methods of the program's interface, in the order of the alphabet.
     */
    public List<String> names() {
      return names;
    }

    /**
     * Run the program from the top, up to the step after the recorded ones, and carry that one out.
     *
     * @param arguments The arguments of the method that is run, after its steps.
     * @param recorded The steps that are done, with what they returned.
     * @param carryOut Whether to carry out the next step, or only say which it is.
     * @return The step that was done and the one that follows, or the program's result.
     * @throws ApplicationFailure The program itself gave up. Running it again would not help.
     */
    public Progress advance(List<Object> arguments, List<Done> recorded, boolean carryOut) {
      Replay replay;
      try {
        replay = new Replay(maker.newInstance(), recorded, carryOut);
      } catch (ReflectiveOperationException unmade) {
        throw new IllegalStateException("no object of " + module + " could be made", unmade);
      }
      Object inFront = Proxy.newProxyInstance(steps.getClassLoader(), new Class<?>[] {steps}, replay);
      try {
        Object result = run.invoke(null, given(inFront, arguments));
        return new Progress(replay.done, "", plain(result));
      } catch (InvocationTargetException thrown) {
        Throwable error = thrown.getCause();
        if (error instanceof Stop) {
          return new Progress(replay.done, error.getMessage(), null);
        }
        if (error instanceof StepError) {
          throw unchecked(error.getCause());
        }
        if (error instanceof Exception) { // the program itself gives up: running it again would not help
          throw stopped(error);
        }
        throw (Error) error;
      } catch (IllegalAccessException | IllegalArgumentException unfit) {
        throw stopped(unfit); // the arguments are not those the method takes
      }
    }

    /** Put the steps and the arguments in the form the method takes them. */
    private Object[] given(Object inFront, List<Object> arguments) {
      Type[] taken = run.getGenericParameterTypes();
      if (arguments.size() != taken.length - 1) {
        String count = (taken.length - 1) + " arguments and was given " + arguments.size();
        throw new IllegalArgumentException(entry + " takes " + count);
      }
      Object[] given = new Object[taken.length];
      given[0] = inFront;
      for (int at = 1; at < taken.length; at++) {
        given[at] = JSON.convertValue(arguments.get(at - 1), JSON.constructType(taken[at]));
      }
      return given;
    }

    private static ApplicationFailure stopped(Throwable error) {
      String said = error.getMessage() == null ? error.toString() : error.getMessage();
      return ApplicationFailure.newNonRetryableFailureWithCause("the script stopped: " + said, "ScriptStopped", error);
    }
  }

  /** One run of a program: which step it is at, and what to do when it comes to one. */
  private static final class Replay implements InvocationHandler {
    private final Object program;
    private final List<Done> recorded;
    private final boolean carryOut;
    private int position;
    private Done done;

    /**
     * Start at the program's first step.
     *
     * @param program The object that carries a step out.
     * @param recorded The steps that are done, with what they returned.
     * @param carryOut Whether to carry out the next step, or only say which it is.
     */
    Replay(Object program, List<Done> recorded, boolean carryOut) {
      this.program = program;
      this.recorded = recorded;
      this.carryOut = carryOut;
    }

    /**
     * Stand in for one of the program's steps: replay it, carry it out, or stop the program there.
     *
     * @param inFront The object the program called, which stands in front of its steps.
     * @param method The step.
     * @param arguments The arguments the program gave, or null when the step takes none.
     * @return What the step returned, now or when it was recorded.
     * @throws Throwable What leaves the program at this step, or what the program is to see.
     */
    @Override
    public Object invoke(Object inFront, Method method, Object[] arguments) throws Throwable {
      if (method.getDeclaringClass() == Object.class) { // toString, equals and hashCode are no steps
        return method.invoke(program, arguments);
      }
      Object[] given = arguments == null ? new Object[0] : arguments;
      String name = label(method, given);
      int number = position++;
      if (number < recorded.size()) {
        Done before = recorded.get(number);
        if (!name.equals(before.step)) {
          String change = "was " + repr(before.step) + " and is now " + repr(name);
          throw new IllegalStateException("step " + (number + 1) + " " + change + "; was the script changed?");
        }
        return returned(method, before.output);
      }
      if (done != null || !carryOut) {
        throw new Stop(name);
      }
      Object output;
      try {
        // As plain data: what Temporal will hand back later is what the program sees now.
        output = plain(method.invoke(program, given));
      } catch (InvocationTargetException failed) {
        if (failed.getCause() instanceof Exception) {
          throw new StepError(failed.getCause());
        }
        throw failed.getCause();
      } catch (IllegalArgumentException notPlain) {
        throw new StepError(notPlain);
      }
      done = new Done(name, output);
      return returned(method, output);
    }

    /** Give the program a step's recorded output in the type the step returns. */
    private static Object returned(Method method, Object output) {
      Type type = method.getGenericReturnType();
      return type == void.class ? null : JSON.convertValue(output, JSON.constructType(type));
    }
  }

  /** Turn what a step or the program returned into plain data: what JSON can hold. */
  private static Object plain(Object value) {
    return JSON.convertValue(value, Object.class);
  }

  /** Pass on what went wrong as it is, or wrapped the SDK's way if Java wants it declared. */
  private static RuntimeException unchecked(Throwable error) {
    if (error instanceof Error) {
      throw (Error) error;
    }
    return error instanceof RuntimeException ? (RuntimeException) error : Activity.wrap(error);
  }

  /**
   * Describe a call in words: the method's name as a sentence, and the arguments.
   *
   * @param method The step that is called.
   * @param arguments The arguments of the call.
   * @return The step's label.
   */
  static String label(Method method, Object[] arguments) {
    StringBuilder said = new StringBuilder(words(method.getName()));
    for (int at = 0; at < arguments.length; at++) {
      said.append(at == 0 ? " (" : ", ").append(text(arguments[at]));
    }
    said.append(arguments.length == 0 ? "" : ")");
    if (said.codePointCount(0, said.length()) <= LABEL_LENGTH) {
      return said.toString();
    }
    return said.substring(0, said.offsetByCodePoints(0, LABEL_LENGTH - 1)) + "…";
  }

  /**
   * Write a method's name as words: {@code rollItOut} is "Roll it out", {@code sendHTTPRequest} is "Send HTTP request".
   *
   * @param name The method's name.
   * @return The words, the first with a capital letter.
   */
  static String words(String name) {
    StringBuilder said = new StringBuilder();
    for (String word : name.replace('_', ' ').trim().split("(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])| +")) {
      // A word all in capitals is an abbreviation and stays as it is.
      boolean abbreviation = word.length() > 1 && word.equals(word.toUpperCase(Locale.ROOT));
      said.append(said.length() == 0 ? "" : " ").append(abbreviation ? word : word.toLowerCase(Locale.ROOT));
    }
    return said.length() == 0 ? name : Character.toUpperCase(said.charAt(0)) + said.substring(1);
  }

  /**
   * Write plain data as Python's {@code str} does, so a label and a result read the same in both languages.
   *
   * @param value A text, a number, a truth value, nothing, a list or a mapping.
   * @return The text as it is; anything else as {@code repr} writes it.
   */
  static String text(Object value) {
    return value instanceof CharSequence ? value.toString() : repr(value);
  }

  /**
   * Write plain data as Python's {@code repr} does: {@code 'us-east'}, {@code 214}, {@code True}, {@code None},
   * {@code ['a', 2.5]}, {@code {'checks': 214}}.
   *
   * @param value A text, a number, a truth value, nothing, a list or a mapping.
   * @return Its text.
   */
  static String repr(Object value) {
    if (value == null) {
      return "None";
    }
    if (value instanceof Boolean) {
      return (Boolean) value ? "True" : "False";
    }
    if (value instanceof Double || value instanceof Float) {
      return Numbers.repr(Double.parseDouble(value.toString()));
    }
    if (value instanceof CharSequence) {
      return quoted(value.toString());
    }
    List<String> parts = new ArrayList<>();
    if (value instanceof Map) {
      for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
        parts.add(repr(entry.getKey()) + ": " + repr(entry.getValue()));
      }
      return "{" + String.join(", ", parts) + "}";
    }
    if (value instanceof Collection) {
      for (Object one : (Collection<?>) value) {
        parts.add(repr(one));
      }
      return "[" + String.join(", ", parts) + "]";
    }
    if (value.getClass().isArray()) {
      for (int at = 0; at < Array.getLength(value); at++) {
        parts.add(repr(Array.get(value, at)));
      }
      return "[" + String.join(", ", parts) + "]";
    }
    return value.toString();
  }

  /**
   * Write a text in quotes as Python does: single ones, unless the text has one and no double one, and a character
   * that cannot be seen by its number.
   */
  private static String quoted(String text) {
    char quote = text.indexOf('\'') >= 0 && text.indexOf('"') < 0 ? '"' : '\'';
    StringBuilder written = new StringBuilder().append(quote);
    for (int at = 0; at < text.length(); at += Character.charCount(text.codePointAt(at))) {
      int letter = text.codePointAt(at);
      if (letter == quote || letter == '\\') {
        written.append('\\').appendCodePoint(letter);
      } else if (letter == '\n' || letter == '\r' || letter == '\t') {
        written.append(letter == '\n' ? "\\n" : letter == '\r' ? "\\r" : "\\t");
      } else if (!unseen(letter)) {
        written.appendCodePoint(letter);
      } else {
        written.append(String.format(letter < 0x100 ? "\\x%02x" : letter < 0x10000 ? "\\u%04x" : "\\U%08x", letter));
      }
    }
    return written.append(quote).toString();
  }

  /**
   * Say whether Python writes a character by its number: a control or format character, a separator other than the
   * space, half of a pair, or one for private use. A character this Java does not know is written as it is, because
   * it is more often one that Unicode has named since than one that has no meaning.
   */
  private static boolean unseen(int letter) {
    switch (Character.getType(letter)) {
      case Character.CONTROL:
      case Character.FORMAT:
      case Character.SURROGATE:
      case Character.PRIVATE_USE:
      case Character.LINE_SEPARATOR:
      case Character.PARAGRAPH_SEPARATOR:
        return true;
      case Character.SPACE_SEPARATOR:
        return letter != ' ';
      default:
        return false;
    }
  }

  /** The name of the step, under the name Python gives it: a worker carries it out for the one program it runs. */
  @ActivityInterface
  public interface Steps {
    /**
     * Carry out the program's next step.
     *
     * @param arguments The arguments of the method that is run, after its steps.
     * @param recorded The steps that are done, with what they returned.
     * @return The step that was done and the one that follows, or the program's result.
     */
    @ActivityMethod(name = "run_step")
    Progress runStep(List<Object> arguments, List<Done> recorded);
  }

  /** The activity, bound to the one program this worker runs. */
  public static final class StepsImpl implements Steps {
    private final Script script;

    /**
     * Bind the activity to a program.
     *
     * @param script The program whose steps this worker carries out.
     */
    public StepsImpl(Script script) {
      this.script = script;
    }

    /**
     * {@inheritDoc}
     *
     * <p>The program runs on a thread of its own, so that this one can tell Temporal twice a second that the step is
     * alive, however long the step takes. A cancel is heard here; a step that is under way then finishes by itself,
     * and what it returns is not recorded.
     */
    @Override
    public Progress runStep(List<Object> arguments, List<Done> recorded) {
      FutureTask<Progress> advance = new FutureTask<>(() -> script.advance(arguments, recorded, true));
      Thread program = new Thread(advance, "a step of " + script.module());
      program.setDaemon(true);
      program.start();
      try {
        while (true) {
          Work.heartbeat(null);
          try {
            return advance.get(Work.HEARTBEAT_EVERY_MILLIS, TimeUnit.MILLISECONDS);
          } catch (TimeoutException atWork) {
            continue;
          }
        }
      } catch (ExecutionException failed) {
        throw unchecked(failed.getCause());
      } catch (InterruptedException stopped) {
        Thread.currentThread().interrupt();
        throw Activity.wrap(stopped);
      }
    }
  }

  /** The workflow's name: Python's. */
  @WorkflowInterface
  public interface ScriptWorkflow {
    /**
     * Step through the program.
     *
     * @param job The arguments, and the first step.
     * @return What the program returns.
     */
    @WorkflowMethod(name = "ScriptWorkflow")
    Object run(Job job);
  }

  /** One run of a program, kept by Temporal. */
  public static final class ScriptWorkflowImpl implements ScriptWorkflow {
    /** Make the workflow. The worker makes one for each run it carries out. */
    public ScriptWorkflowImpl() {}

    @Override
    public Object run(Job job) {
      List<Done> recorded = new ArrayList<>();
      Progress progress = new Progress(null, job.first, null);
      try {
        while (progress.next != null && !progress.next.isEmpty()) {
          progress = Policy.steps(Steps.class, STEP_SECONDS, progress.next).runStep(job.arguments, recorded);
          if (progress.done != null) {
            recorded.add(progress.done);
          }
        }
      } catch (RuntimeException error) {
        if (Cancel.isCancel(error)) {
          // The cancel came through the step the run was waiting for. Thrown as it is, the run would end as failed.
          throw Cancel.cancelled(error);
        }
        throw error;
      }
      return progress.result;
    }
  }

  /**
   * Run a program through Temporal.
   *
   * @param client The connection to Temporal.
   * @param target What to run, written {@code package.Class:method}.
   * @param workflowId The id of the run.
   * @param taskQueue The queue it is started on: {@code TASK_QUEUE} for Java's workers.
   * @param arguments The arguments of the method that is run, after its steps.
   * @return The started workflow.
   */
  public static WorkflowStub start(
      WorkflowClient client, String target, String workflowId, String taskQueue, Object... arguments) {
    List<Object> given = new ArrayList<>(Arrays.asList(arguments));
    String first = new Script(target).advance(given, Collections.<Done>emptyList(), false).next;
    WorkflowOptions options = WorkflowOptions.newBuilder().setWorkflowId(workflowId).setTaskQueue(taskQueue).build();
    ScriptWorkflow workflow = client.newWorkflowStub(ScriptWorkflow.class, options);
    WorkflowClient.start(workflow::run, new Job(given, first));
    return WorkflowStub.fromTyped(workflow);
  }

  /**
   * Run a worker for a program, or start the program.
   *
   * @param line The command line: {@code package.Class:method}, then --name, --slots, --grace and --queue, and
   * {@code --start}
   *     with the program's arguments to run it and wait.
   */
  public static void main(String[] line) {
    List<String> options = new ArrayList<>();
    List<String> targets = new ArrayList<>();
    List<String> start = null;
    for (int at = 0; at < line.length; at++) {
      String word = line[at];
      if (word.equals("--start") || word.startsWith("--start=")) {
        start = new ArrayList<>();
        if (word.startsWith("--start=")) {
          start.add(word.substring("--start=".length()));
        }
        while (at + 1 < line.length && !isOption(line[at + 1])) {
          start.add(line[++at]);
        }
      } else if (isOption(word)) {
        options.add(word);
        if (word.startsWith("--") && !word.contains("=") && !word.equals("--help") && at + 1 < line.length) {
          options.add(line[++at]);
        }
      } else {
        targets.add(word);
      }
    }
    String description = "Run a script as a Temporal workflow. It is named first: package.Class:method";
    Args args =
        Runner.options(description, TASK_QUEUE, "script")
            .option("--start", null, "run it with these arguments, and wait")
            .parse(options.toArray(new String[0]));
    if (targets.isEmpty()) {
      refuse("the following arguments are required: target");
    }
    if (targets.size() > 1) {
      refuse("unrecognized arguments: " + String.join(" ", targets.subList(1, targets.size())));
    }
    if (start != null) {
      startAndWait(targets.get(0), start, args.text("--queue"));
      return;
    }
    Script script = new Script(targets.get(0));
    System.out.println("steps found in " + script.module() + ": " + String.join(", ", script.names()));
    Runner.run(
        args,
        worker -> {
          worker.registerWorkflowImplementationTypes(ScriptWorkflowImpl.class);
          worker.registerActivitiesImplementations(new StepsImpl(script));
        });
  }

  /** Say what is wrong with the command line and end the program with status 2, as {@code argparse} does. */
  private static void refuse(String why) {
    System.err.println("error: " + why);
    System.exit(2);
  }

  /** Say whether a word of the command line is an option: it starts with a dash, and is not a number below zero. */
  private static boolean isOption(String word) {
    return word.startsWith("-") && !word.matches("-\\d+|-\\d*\\.\\d+");
  }

  /**
   * Run a program from the command line, and print its result.
   *
   * @param target What to run, written {@code package.Class:method}.
   * @param arguments The arguments of the method that is run, after its steps.
   * @param taskQueue The queue it is started on.
   */
  private static void startAndWait(String target, List<String> arguments, String taskQueue) {
    String entry = target.contains(":") ? target.substring(target.indexOf(':') + 1) : "";
    String id = "script-" + entry + "-" + String.join("-", arguments);
    WorkflowStub run = start(Connect.connect(), target, id, taskQueue, arguments.toArray());
    System.out.println("started " + id);
    System.out.println(text(run.getResult(Object.class)));
    System.exit(0);
  }
}
