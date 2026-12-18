/*
 * What goes over the line between the workflow in Java and the steps in Python: the dataclasses of
 * `python/training/shared.py`, each as a class with the same fields.
 *
 * What goes over the line is JSON. A Python dataclass arrives here as an object with the same field names, so a field
 * that Python spells `at_step` is named that way to Jackson and `atStep` to Java. `python/training/shared.py` explains
 * what each field is for.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package training;

import blocks.Runner;
import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The shapes of the data. A class that Python sends has a constructor without arguments, for Jackson. */
public final class Shared {
  /** The task queue of the Python workers, which have the steps: the trainers, and the comparison of two versions. */
  public static final String PYTHON_TASK_QUEUE = "training";

  /** The task queue a run is started on for the workflow in Java, and Java workers poll. */
  public static final String TASK_QUEUE = PYTHON_TASK_QUEUE + Runner.LANGUAGE;

  private Shared() {}

  /** Some rows that follow each other in the data. Python may send a `Fault`, which has one field more. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static final class Section {
    public int first;
    public int count;
  }

  /** What the loss of a row usually is at one point of a run, and how far good rows spread around it. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static final class Usual {
    public double loss;
    public double spread;

    /** For Jackson. */
    public Usual() {}

    /**
     * Say what is usual.
     *
     * @param loss The usual loss of a row.
     * @param spread How far good rows spread around it.
     */
    public Usual(double loss, double spread) {
      this.loss = loss;
      this.spread = spread;
    }
  }

  /** The workflow's input. It goes back to Python with every segment, so nothing of it may be lost here. */
  public static final class TrainingRequest {
    @JsonProperty("run_id")
    public String runId;

    public String table;
    public Integer version;
    public int seed;

    @JsonProperty("rows_per_step")
    public int rowsPerStep;

    public int rounds;

    @JsonProperty("steps_per_checkpoint")
    public int stepsPerCheckpoint;

    public double spike;

    @JsonProperty("leave_out")
    public List<Section> leaveOut = new ArrayList<>();

    @JsonProperty("step_seconds")
    public double stepSeconds;

    @JsonProperty("steps_queue")
    public String stepsQueue;

    @JsonProperty("in_order")
    public boolean inOrder;

    /** Fields that a newer Python side sends and this side does not know. They are handed on as they came. */
    @JsonAnySetter @JsonAnyGetter public Map<String, Object> more = new LinkedHashMap<>();
  }

  /** What is decided once, before the first step: the version, the rows of each step, the untrained checkpoint. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static final class Plan {
    public int version;
    public List<List<Integer>> steps;
    public String start;
    public Usual usual;
  }

  /** The steps between two checkpoints, as a trainer is asked to train them. */
  public static final class Segment {
    public TrainingRequest request;
    public int version;
    public String checkpoint;
    public int first;
    public List<List<Integer>> steps;
    public Usual usual;

    @JsonProperty("left_out")
    public List<Integer> leftOut;
  }

  /** What came of a segment: a checkpoint, or the step that ran into a bad section and the rows of that section. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static final class Trained {
    public List<Double> losses;
    public Usual usual;
    public String checkpoint;

    @JsonProperty("spike_step")
    public Integer spikeStep;

    @JsonProperty("spike_loss")
    public Double spikeLoss;

    public List<Integer> bad = new ArrayList<>();
  }

  /** What differs between two versions of the table, by the numbers of the rows. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static final class Difference {
    public List<Integer> changed = new ArrayList<>();
    public List<Integer> removed = new ArrayList<>();
    public List<Integer> added = new ArrayList<>();
  }

  /** One time the run left rows out, or went on with another version of the data. */
  public static final class RollBack {
    public String why;
    public List<Integer> rows;

    @JsonProperty("at_step")
    public int atStep;

    @JsonProperty("back_to")
    public int backTo;
  }

  /** The workflow's result. */
  public static final class TrainingResult {
    public String checkpoint;
    public int version;
    public int steps;
    public double loss;

    @JsonProperty("left_out")
    public List<Integer> leftOut;

    public List<RollBack> rollbacks;
  }
}
