/*
 * `Where.CodeLine`: lets any workflow say which line of its own code it is standing on. `blocks/where.py` in Java.
 *
 * A worker that is given this interceptor answers one more query, `code_line`, for every workflow it runs. The
 * workflow's code does not change and does not know. The answer is the line in the workflow's own file, also while a
 * shared helper from another file is doing the waiting:
 *
 *     Runner.run(args, new Runner.With().factory(options -> options.setWorkerInterceptors(new Where.CodeLine())), ...)
 *
 * The file is the one the workflow's class was compiled from, `<Name>Impl.java`. A Python worker answers the same
 * query with a line of its `.py` file; the two numbers are lines of two different files.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package blocks;

import io.temporal.common.interceptors.WorkerInterceptorBase;
import io.temporal.common.interceptors.WorkflowInboundCallsInterceptor;
import io.temporal.common.interceptors.WorkflowInboundCallsInterceptorBase;
import io.temporal.common.interceptors.WorkflowOutboundCallsInterceptor;
import io.temporal.common.interceptors.WorkflowOutboundCallsInterceptor.RegisterQueryInput;
import io.temporal.workflow.Workflow;
import java.lang.reflect.Type;

/** The query that says where a workflow stands, and the interceptor that adds it. */
public final class Where {
  /** The query's name. */
  public static final String QUERY = "code_line";

  private Where() {}

  /**
   * Find in a paused thread's calls the innermost one that is in the same file as a class.
   *
   * @param calls What the thread is in the middle of, the innermost call first.
   * @param code The class whose file counts: the workflow's. A class written inside it is in the same file.
   * @return The line's number, or null when no call is in that file.
   */
  public static Integer lineOf(StackTraceElement[] calls, Class<?> code) {
    String file = topLevel(code.getName());
    for (StackTraceElement call : calls) {
      if (topLevel(call.getClassName()).equals(file) && call.getLineNumber() > 0) {
        return call.getLineNumber();
      }
    }
    return null;
  }

  /** Name the class that a file is named after: {@code live.OrderImpl} for {@code live.OrderImpl$1}. */
  private static String topLevel(String name) {
    int inner = name.indexOf('$');
    return inner < 0 ? name : name.substring(0, inner);
  }

  /** The interceptor to give to a worker's factory: {@code options.setWorkerInterceptors(new Where.CodeLine())}. */
  public static final class CodeLine extends WorkerInterceptorBase {
    /** Make the interceptor, for a worker's factory. */
    public CodeLine() {}

    /**
     * Wrap each workflow in what answers the query.
     *
     * @param next What runs the workflow.
     * @return The same, with the query added before the workflow's own code starts.
     */
    @Override
    public WorkflowInboundCallsInterceptor interceptWorkflow(WorkflowInboundCallsInterceptor next) {
      return new AnswersCodeLine(next);
    }
  }

  /** Adds the query to one workflow before its own code starts. */
  private static final class AnswersCodeLine extends WorkflowInboundCallsInterceptorBase {
    private WorkflowOutboundCallsInterceptor workflow;

    AnswersCodeLine(WorkflowInboundCallsInterceptor next) {
      super(next);
    }

    @Override
    public void init(WorkflowOutboundCallsInterceptor outboundCalls) {
      workflow = outboundCalls;
      super.init(outboundCalls);
    }

    /** Add the query, then run the workflow as usual. The thread that runs it is the one the query looks at. */
    @Override
    public WorkflowOutput execute(WorkflowInput input) {
      Thread running = Thread.currentThread();
      workflow.registerQuery(
          new RegisterQueryInput(
              QUERY,
              new Class<?>[0],
              new Type[0],
              unused -> {
                Object code = Workflow.getInstance();
                return code == null ? null : lineOf(running.getStackTrace(), code.getClass());
              }));
      return super.execute(input);
    }
  }
}
