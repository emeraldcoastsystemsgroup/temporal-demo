/*
 * A ticket, as code: collect the evidence, get advice, ask in the ticket, fix it, check it, and close the ticket.
 * `TicketWorkflow` of `tickets/workflow.py` in Java.
 *
 * It is the incident of the Live code page, with a ticket system in the place of the page. People stay where they
 * work: they read the ticket, and their comment is the decision.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package tickets;

import blocks.HumanTask;
import blocks.Inbox.Message;
import blocks.Kubernetes;
import blocks.Policy;
import connect.Shared.Call;
import connect.Shared.Once;
import io.temporal.failure.ActivityFailure;
import io.temporal.workflow.Async;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.Promise;
import io.temporal.workflow.TimerOptions;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import live.Advice;
import live.Shared.Evidence;
import live.Shared.Release;
import live.Steps;
import tickets.Shared.Ticket;

/** One ticket, from its opening to its end. */
public final class TicketWorkflowImpl extends HumanTask implements TicketWorkflow {
  /** How many fixes are tried before a person takes over. */
  static final int TRIES = 3;

  /** How long without an answer until the workflow looks for itself and reminds people. */
  static final Duration USUAL_PATIENCE = Duration.ofMinutes(2);

  /** How long without an answer until the workflow gives up waiting. */
  static final Duration USUAL_LIMIT = Duration.ofMinutes(10);

  /** The same as {@code USUAL_PATIENCE}, for an urgent ticket. */
  static final Duration SOON_PATIENCE = Duration.ofSeconds(15);

  /** The same as {@code USUAL_LIMIT}, for an urgent ticket. */
  static final Duration SOON_LIMIT = Duration.ofSeconds(45);

  /** The answer of a person who closes the ticket. */
  static final String CLOSED = "closed";

  /** The label of the wait for a comment. When it ends, the workflow reads the ticket itself. */
  private static final String LOOK_AGAIN = "look into the ticket, in case a message was lost";

  /** The signs around a decision that do not belong to it, such as the stars of bold text. */
  private static final String AROUND = " \t/*_`.!";

  /** The messages nobody has taken yet, by their kind, oldest first. */
  private final Map<String, Deque<Message>> messages = new HashMap<>();

  /** The ids of the messages that came, so one that comes twice counts once. */
  private final Set<String> seen = new HashSet<>();

  /** Where the ticket is, as the arguments of the ticket system's operations. */
  private final Map<String, Object> here = new LinkedHashMap<>();

  /** How many comments this run has written. Each one's mark carries its number. */
  private int written;

  /** Make the workflow. The worker makes one for each run it carries out. */
  public TicketWorkflowImpl() {}

  @Override
  public String run(Ticket ticket) {
    here.put("owner", Shared.OWNER);
    here.put("repo", Shared.PROJECT);
    here.put("index", ticket.number);
    write("Thank you, @" + ticket.by + ". I am looking at the checkout now.", "Answer the ticket");
    List<String> tried = new ArrayList<>();
    while (tried.size() < TRIES) {
      Promise<List<String>> log = Async.function(step("Read the log")::readLog);
      Promise<List<Release>> releases = Async.function(step("List the releases")::listReleases);
      Evidence evidence = new Evidence(log.get(), releases.get(), new ArrayList<>(tried));
      live.Shared.Advice said;
      try {
        said = ask("Ask the model").askModel(evidence);
      } catch (ActivityFailure noAdvice) {
        said = null;
      }
      double now = Workflow.currentTimeMillis() / 1000.0;
      Advice.Weighed asked = Advice.weigh(said, evidence, now);
      write(report(evidence, said, asked.question, asked.choices, now), "Put the question into the ticket");

      String fix = answer(asked.question, asked.choices);
      if (fix.equals(CLOSED)) {
        return "closed by a person";
      }
      if (fix.equals(Advice.HAND_OVER)) {
        break;
      }
      step("Apply the fix").applyFix(fix, releases.get().get(0).version);
      if (Boolean.TRUE.equals(step("Check production").checkoutWorks())) {
        write("Done: " + fix + ". Ten test orders went through. I close this ticket.", "Report the fix");
        change("Close the ticket", Collections.<String, Object>singletonMap("state", "closed"));
        return "fixed: " + fix;
      }
      tried.add(fix);
      write("Done: " + fix + ". It did not help. I look again.", "Report that it did not help");
    }
    label(Shared.NEEDS_PERSON);
    write("@" + Shared.OWNER + ": this one needs a person. I changed nothing more.", "Hand the ticket over");
    return "handed over to a person";
  }

  @Override
  public void message(Message message) {
    if (seen.add(message.id)) {
      messages.computeIfAbsent(message.kind, unused -> new ArrayDeque<>()).addLast(message);
    }
  }

  // ---------------------------------------------------------------------------------------------- the answer

  /** Wait for a decision: a comment in the ticket, or a button on the page. Whichever comes first counts. */
  private String answer(String question, List<String> choices) {
    Call urgency = new Call(here).keep("labels");
    Map<?, ?> now = (Map<?, ?>) connect.Shared.use("gitea.issueGetIssue", "How urgent is it?", urgency);
    boolean urgent = false;
    for (Object label : (List<?>) now.get("labels")) {
      urgent = urgent || Shared.URGENT.equals(((Map<?, ?>) label).get("name"));
    }
    Duration patience = urgent ? SOON_PATIENCE : USUAL_PATIENCE;
    Duration limit = urgent ? SOON_LIMIT : USUAL_LIMIT;
    List<Promise<String>> waits = new ArrayList<>();
    CancellationScope both =
        Workflow.newCancellationScope(
            () -> {
              waits.add(Async.function(() -> human.ask(question, choices, limit, Advice.HAND_OVER)));
              waits.add(Async.function(() -> listen(choices, patience)));
            });
    both.run();
    Promise.anyOf(waits).get();
    // The page's answer counts when both came at once. The other wait ends here, with its timer.
    Promise<String> first = waits.get(0).isCompleted() ? waits.get(0) : waits.get(1);
    both.cancel();
    return first.get();
  }

  /** Read the comments until one of them is a decision by somebody who may take it. */
  private String listen(List<String> choices, Duration patience) {
    boolean reminded = false;
    while (true) {
      // A message that is there already needs no wait. A wait would leave a timer in the history that Python's
      // run of the same ticket does not have.
      boolean came = waiting();
      if (!came) {
        TimerOptions lookAgain = TimerOptions.newBuilder().setSummary(LOOK_AGAIN).build();
        came = Workflow.await(patience, lookAgain, this::waiting);
      }
      if (!came) {
        if (!look() && !reminded) {
          reminded = true;
          label(Shared.WAITING);
          write("@" + Shared.OWNER + ": I am still waiting for an answer.", "Remind people");
        }
        continue;
      }
      if (has("closed")) {
        return CLOSED;
      }
      Map<String, Object> said = messages.get("comment").removeFirst().data;
      String person = String.valueOf(said.get("by"));
      String choice = chosen(String.valueOf(said.get("text")), choices);
      if (choice == null) {
        write("@" + person + ": I need one of these: " + asList(choices) + ".", "Ask for a clear answer");
      } else if (!mayChange(person)) {
        write("@" + person + ": only somebody who may change this project decides.", "Say no");
      } else {
        return choice;
      }
    }
  }

  /** Say whether a comment or the news that the ticket was closed waits to be read. */
  private boolean waiting() {
    return has("comment") || has("closed");
  }

  private boolean has(String kind) {
    Deque<Message> kept = messages.get(kind);
    return kept != null && !kept.isEmpty();
  }

  /**
   * Read the ticket's comments, in case the ticket system could not deliver one.
   *
   * @return Whether there was one that nobody had told us about.
   */
  private boolean look() {
    Call comments = new Call(here).keep("id", "body", "user");
    List<?> found = (List<?>) connect.Shared.use("gitea.issueGetComments", "Look for an answer", comments);
    List<Message> missed = new ArrayList<>();
    for (Object one : found) {
      Map<?, ?> comment = (Map<?, ?>) one;
      Message message = Door.comment(comment);
      boolean ours = Shared.ROBOT.equals(((Map<?, ?>) comment.get("user")).get("login"));
      if (!ours && !seen.contains(message.id)) {
        missed.add(message);
      }
    }
    for (Message message : missed) {
      message(message);
    }
    return !missed.isEmpty();
  }

  /** Ask the ticket system whether this person may change the project. */
  private boolean mayChange(String person) {
    Map<String, Object> where = new LinkedHashMap<>();
    where.put("owner", Shared.OWNER);
    where.put("repo", Shared.PROJECT);
    where.put("collaborator", person);
    Call permission = new Call(where).keep("permission");
    Map<?, ?> may =
        (Map<?, ?>) connect.Shared.use("gitea.repoGetRepoPermissions", "May " + person + " decide?", permission);
    return Arrays.asList("owner", "admin", "write").contains(may.get("permission"));
  }

  // ---------------------------------------------------------------------------------------------- the ticket

  /** Write a comment, exactly once: an invisible mark in it lets a second attempt find it. */
  private void write(String text, String summary) {
    written += 1;
    String run = Workflow.getInfo().getRunId();
    String mark = "<!-- " + Workflow.getInfo().getWorkflowId() + "/" + run.substring(0, 8) + "/" + written + " -->";
    Once once = new Once(mark, "gitea.issueGetComments", here);
    Map<String, Object> body = Collections.<String, Object>singletonMap("body", text + "\n\n" + mark);
    connect.Shared.use("gitea.issueCreateComment", summary, new Call(here).body(body).keep("id").once(once));
  }

  /** Put a label on the ticket. Twice is the same as once. */
  private void label(String name) {
    Map<String, Object> body = Collections.<String, Object>singletonMap("labels", Collections.singletonList(name));
    Call labelled = new Call(here).body(body).keep("name").repeatable();
    connect.Shared.use("gitea.issueAddLabel", "Label it: " + name, labelled);
  }

  /** Change fields of the ticket. Twice is the same as once. */
  private void change(String summary, Map<String, Object> changes) {
    connect.Shared.use("gitea.issueEditIssue", summary, new Call(here).body(changes).keep("state").repeatable());
  }

  /** Every step's timeouts and retries, and its label: tried again until it works. */
  private static Steps step(String summary) {
    return Policy.steps(Steps.class, 60, summary);
  }

  /** The same for the model, but it gets three tries. The ticket does not depend on it. */
  private static Steps ask(String summary) {
    return Workflow.newActivityStub(Steps.class, Policy.limitedOptions(30, 3, summary).build());
  }

  // ---------------------------------------------------------------------------------------------- plain code

  /**
   * Read a decision in a comment. It is one of the choices, and nothing is guessed.
   *
   * @param text The comment. A quoted line does not count.
   * @param choices What can be chosen. "Yes" stands for the first one.
   * @return The choice, or null when the comment does not begin with one.
   */
  public static String chosen(String text, List<String> choices) {
    List<String> own = new ArrayList<>();
    for (String line : Kubernetes.splitLines(text)) {
      if (!line.startsWith(">")) {
        own.add(line);
      }
    }
    String lowered = String.join(" ", own).toLowerCase(Locale.ROOT);
    int from = 0;
    int to = lowered.length();
    while (from < to && AROUND.indexOf(lowered.charAt(from)) >= 0) {
      from++;
    }
    while (to > from && AROUND.indexOf(lowered.charAt(to - 1)) >= 0) {
      to--;
    }
    String words = lowered.substring(from, to).replace('-', ' ');
    String[] split = Advice.squeezed(words).split(" ");
    if (split[0].equals("yes")) {
      return choices.get(0);
    }
    for (String choice : choices) {
      if (words.startsWith(choice)) {
        return choice;
      }
    }
    return null;
  }

  /**
   * Write the choices for a comment.
   *
   * @param choices What can be chosen.
   * @return The choices in bold, with commas between them.
   */
  public static String asList(List<String> choices) {
    List<String> bold = new ArrayList<>();
    for (String choice : choices) {
      bold.add("**" + choice + "**");
    }
    return String.join(", ", bold);
  }

  /**
   * Write what was found, what the model thinks of it, and the question.
   *
   * @param evidence What is known.
   * @param said The model's advice, or null when it gave none.
   * @param question What has to be decided.
   * @param choices What can be chosen, the recommended one first.
   * @param now The time, in Unix seconds.
   * @return The comment, in Markdown.
   */
  public static String report(
      Evidence evidence, live.Shared.Advice said, String question, List<String> choices, double now) {
    Release running = evidence.releases.get(0);
    List<String> lines = new ArrayList<>();
    lines.add("The checkout runs **" + running.version + "**, released by " + running.by + ". It wrote:");
    lines.add("");
    lines.add("```");
    lines.addAll(evidence.log.subList(Math.max(0, evidence.log.size() - 6), evidence.log.size()));
    lines.add("```");
    if (said != null) {
      lines.add("");
      lines.add("A model says: " + said.cause + " It recommends **" + said.fix + "**. Checked by plain code:");
      lines.add("");
      for (Advice.Check one : Advice.check(said, evidence, now)) {
        lines.add("- [" + (one.ok ? "x" : " ") + "] " + one.text);
      }
    }
    lines.add("");
    lines.add(question + " Answer with " + asList(choices) + ".");
    return String.join("\n", lines);
  }
}
