/*
 * What n8n, the workflow and the activities pass to each other: `n8n/shared.py` in Java.
 *
 * The wrapper inside n8n, `python/n8n/attach.cjs`, is there once for both languages. It starts each run on the task
 * queue its variable TEMPORAL_TASK_QUEUE names, `n8n` when nothing is set, so that variable decides which language
 * follows n8n's runs: `TEMPORAL_TASK_QUEUE=n8n-java` hands them to the worker of this folder.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import blocks.Runner;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** What the workflow, its steps and the wrapper inside n8n agree on. */
public final class Shared {
  /** The task queue the Python worker beside n8n polls. A run started there is followed by Python. */
  public static final String PYTHON_TASK_QUEUE = "n8n";

  /** The task queue the Java worker beside n8n polls. Created by the service on first use. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  /** The variable that names the wrapper's address for the worker: Python's worker reads the same one. */
  public static final String ATTACHED = "N8N_ATTACHED";

  /** Where the wrapper listens when the variable is not set: inside n8n's own pod. */
  public static final String ATTACHED_IN_THE_POD = "http://127.0.0.1:5699";

  private Shared() {}

  /** The web request that started a run, so it can be sent again. */
  public static final class Request {
    /** The request's method, for example {@code POST}. */
    public String method;

    /** The path of n8n's web address that took the request. */
    public String path;

    /** What the request carried, as plain data. */
    public Object body;

    /** Make an empty request, for the converter to fill. */
    public Request() {}
  }

  /** One run of an n8n workflow: the request, and the name of its first node. */
  public static final class Start {
    /** The request that started the run. */
    public Request request;

    /** The name of the run's first node. */
    public String node;

    /** Make an empty start, for the converter to fill. */
    public Start() {}
  }

  /** One node that ran: what it gave, or the error it ended with. {@code next} is the node that follows, if any. */
  public static final class Finished {
    /** The node's name. */
    public String node;

    /** What the node gave, as plain data. */
    public Object output;

    /** The error the node ended with, its {@code name} and its {@code message}, or null. */
    public Map<String, String> error;

    /** The node that follows, or null at the end of the run. */
    public String next;

    /** Make an empty node, for the converter to fill. */
    public Finished() {}
  }

  /** A run to send to n8n again, with what is recorded of it. */
  public static final class Again {
    /** The request that started the run. */
    public Request request;

    /** The nodes that ran, in order. */
    public List<Finished> finished = new ArrayList<>();

    /** Make an empty run, for the converter to fill. */
    public Again() {}

    /**
     * Make a run to send again.
     *
     * @param request The request that started the run.
     * @param finished The nodes that ran, in order.
     */
    public Again(Request request, List<Finished> finished) {
      this.request = request;
      this.finished = new ArrayList<>(finished);
    }
  }
}
