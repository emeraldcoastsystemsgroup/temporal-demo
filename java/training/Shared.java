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

  /** Some rows that follow each other in the data. Python may send a {@code Fault}, which has one field more. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static final class Section {
    /** The number of the section's first row. */
    public int first;

    /** How many rows it has. */
    public int count;

    /** Make an empty one, for JSON to fill. */
    public Section() {}
  }

  /** What the loss of a row usually is at one point of a run, and how far good rows spread around it. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static final class Usual {
    /** The median loss of a row. */
    public double loss;

    /** How far the losses of good rows lie from it, as a standard deviation that a few bad rows do not move. */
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
    /** The run's name, also used as the workflow id. */
    @JsonProperty("run_id")
    public String runId;

    /** The address of the Delta Lake table that holds the data. */
    public String table;

    /**
     * The version of the table to train on, or null for the newest one when the run is planned. The run keeps to it,
     * whatever is written to the table later, until it is told to use another.
     */
    public Integer version;

    /** What the adapter's first numbers and the order of the rows are drawn from. */
    public int seed;

    /** How many rows one training step uses. */
    @JsonProperty("rows_per_step")
    public int rowsPerStep;

    /** How many times the run goes through the data (epochs). */
    public int rounds;

    /**
     * How many steps are trained between two checkpoints. It is the most a roll back to the last checkpoint repeats,
     * and
     * the most a lost worker costs.
     */
    @JsonProperty("steps_per_checkpoint")
    public int stepsPerCheckpoint;

    /** How far off, in spreads summed over neighbouring rows, a section must be to count as bad. */
    public double spike;

    /** Sections known to be bad before the run starts. They are never trained on. */
    @JsonProperty("leave_out")
    public List<Section> leaveOut = new ArrayList<>();

    /** How long one step may take. The small trainer waits this long at each step, so that a run can be watched. */
    @JsonProperty("step_seconds")
    public double stepSeconds;

    /** The task queue of the workers that train, or null for the workflow's own queue. */
    @JsonProperty("steps_queue")
    public String stepsQueue;

    /**
     * Whether the rows are read in the order of the table, as data that arrives over time is read. A section is then
     * first used late in the run, and going back past it keeps what was trained before it. Otherwise each round
     * shuffles
     * them.
     */
    @JsonProperty("in_order")
    public boolean inOrder;

    /** Fields that a newer Python side sends and this side does not know. They are handed on as they came. */
    @JsonAnySetter @JsonAnyGetter public Map<String, Object> more = new LinkedHashMap<>();

    /** Make an empty one, for JSON to fill. */
    public TrainingRequest() {}
  }

  /** What is decided once, before the first step: the version, the rows of each step, the untrained checkpoint. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static final class Plan {
    /** The version of the table the run was planned on. */
    public int version;

    /**
     * The numbers of the rows each step trains on, in order. Recorded, so that a step repeated after a roll back gets
     * the same rows, whatever a random generator would draw today.
     */
    public List<List<Integer>> steps;

    /** The name of the checkpoint before any training. */
    public String start;

    /** What the loss of a row usually is before any training. */
    public Usual usual;

    /** Make an empty one, for JSON to fill. */
    public Plan() {}
  }

  /** The steps between two checkpoints, as a trainer is asked to train them. */
  public static final class Segment {
    /** The run. */
    public TrainingRequest request;

    /** The version of the table to read the rows from. */
    public int version;

    /** The name of the checkpoint to start from. */
    public String checkpoint;

    /** The number of the first step, counted from 1. */
    public int first;

    /** The rows of each step, without the rows the run leaves out. */
    public List<List<Integer>> steps;

    /** What the loss of a row usually is at that checkpoint. */
    public Usual usual;

    /** The rows the run leaves out. They are no evidence against the rows next to them any more. */
    @JsonProperty("left_out")
    public List<Integer> leftOut;

    /** Make an empty one, for JSON to fill. */
    public Segment() {}
  }

  /** What came of a segment: a checkpoint, or the step that ran into a bad section and the rows of that section. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static final class Trained {
    /** The mean loss of each step that trained on something, in order. */
    public List<Double> losses;

    /** What the loss of a row usually was in these steps, or null when none of them trained on anything. */
    public Usual usual;

    /** The name of the checkpoint after the last step, or null when a step stopped the segment. */
    public String checkpoint;

    /** The number of the step that stopped the segment, or null. */
    @JsonProperty("spike_step")
    public Integer spikeStep;

    /**
     * The highest loss of a row in that step, or null when it was infinite or not a number: JSON has no word for
     * either.
     */
    @JsonProperty("spike_loss")
    public Double spikeLoss;

    /**
     * The rows of the bad sections that step ran into. Empty when the loss was not a number any more and no row
     * explains
     * it.
     */
    public List<Integer> bad = new ArrayList<>();

    /** Make an empty one, for JSON to fill. */
    public Trained() {}
  }

  /** What differs between two versions of the table, by the numbers of the rows. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public static final class Difference {
    /** Rows that are in both, with other contents. */
    public List<Integer> changed = new ArrayList<>();

    /** Rows that are only in the older one. */
    public List<Integer> removed = new ArrayList<>();

    /** Rows that are only in the newer one. */
    public List<Integer> added = new ArrayList<>();

    /** Make an empty one, for JSON to fill. */
    public Difference() {}
  }

  /** One time the run left rows out, or went on with another version of the data. */
  public static final class RollBack {
    /** Who found the rows: the run, a person, or a new version of the table. */
    public String why;

    /** The rows left out from then on, or the rows that differ in the new version. */
    public List<Integer> rows;

    /**
     * How many steps the run had trained when they were found. For rows a person named, the steps kept at a checkpoint
     * by then.
     */
    @JsonProperty("at_step")
    public int atStep;

    /** How many of those steps it kept afterwards: the checkpoint it went on from. */
    @JsonProperty("back_to")
    public int backTo;

    /** Make an empty one, for JSON to fill. */
    public RollBack() {}
  }

  /** The workflow's result. */
  public static final class TrainingResult {
    /** The name of the finished adapter's checkpoint. */
    public String checkpoint;

    /** The version of the table it was trained on. */
    public int version;

    /** How many steps made it. */
    public int steps;

    /** How wrong it is about the rows that were held back. */
    public double loss;

    /** The rows that were never trained on, or whose training was taken back. */
    @JsonProperty("left_out")
    public List<Integer> leftOut;

    /** Each time rows were left out or the data moved, in order. */
    public List<RollBack> rollbacks;

    /** Make an empty one, for JSON to fill. */
    public TrainingResult() {}
  }
}
