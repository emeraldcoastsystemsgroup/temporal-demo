/*
 * Opening a new customer, when half of the work is waiting for somebody else. `business/onboarding.py` in Java.
 *
 *     open the record
 *     side by side:  the identity check, whose answer comes later, with reminders while documents are missing
 *                    the sanctions list
 *     unclear?       a person reviews it
 *     side by side:  activate the customer, create the master record in the finance system, say welcome
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import blocks.Cancel;
import blocks.HumanTask;
import blocks.Inbox;
import blocks.Policy;
import business.Shared.Application;
import io.temporal.workflow.Async;
import io.temporal.workflow.Promise;
import java.time.Duration;
import java.util.Arrays;

/**
 * The application's process. {@code HumanTask} gives it the question for a person and the {@code decide} update that
 * answers it;
 * its {@code Inbox} keeps the identity provider's answer until the application asks for it.
 */
public final class OnboardingWorkflowImpl extends HumanTask implements OnboardingWorkflow {
  /** From this match, in percent, nobody needs to look at the identity check. */
  public static final int CLEAR_MATCH = 90;

  private final Inbox inbox = new Inbox();
  private String stage = "received";

  /** Make the workflow. The worker makes one for each run it carries out. */
  public OnboardingWorkflowImpl() {}

  @Override
  public OnboardingResult run(Application who) {
    try {
      return decideAbout(who);
    } catch (RuntimeException error) {
      if (!Cancel.isCancel(error)) {
        throw error;
      }
      throw Cancel.cancelled(error); // a cancel that came through a step ends it as cancelled, not as failed
    }
  }

  /** Check the applicant, decide, and open or close the record. */
  private OnboardingResult decideAbout(Application who) {
    Steps.step(
        "Open the customer record", Activities.General.class, steps -> steps.openCustomer(who.customerId, who.name));
    stage = "checking";
    // Both begin now, each in a thread of the workflow, and the application goes on when both have ended.
    Promise<Integer> match = Async.function(() -> identity(who));
    Promise<Boolean> listed =
        Async.function(
            () ->
                Steps.step(
                    "Look up the sanctions list",
                    Activities.General.class,
                    steps -> steps.onSanctionsList(who.customerId, who.name)));
    Promise.allOf(match, listed).get();
    stage = "deciding";
    if (listed.get()) {
      return decline(who, "the name is on the sanctions list");
    }
    if (match.get() == null) {
      return decline(who, "the documents never came");
    }
    if (match.get() < CLEAR_MATCH && !reviewed(who, match.get())) {
      return decline(who, "declined in the review");
    }

    stage = "opening the account";
    Promise.allOf(
            Async.function(
                () ->
                    Steps.step(
                        "Activate the customer",
                        Activities.General.class,
                        steps -> steps.setCustomer(who.customerId, "active"))),
            Async.function(
                () ->
                    Steps.step(
                        "Create the finance record",
                        Activities.Finance.class,
                        steps -> steps.postDocument(who.customerId, who.customerId, "customer", 0.0))),
            Async.function(
                () ->
                    Steps.step(
                        "Say welcome",
                        Activities.General.class,
                        steps -> steps.tellCustomer(who.customerId, "Welcome, " + who.name))))
        .get();
    stage = "customer";
    return new OnboardingResult(who.customerId, "customer", "");
  }

  /** Wait for the identity check's match in percent. It is null when the documents never came. */
  private Integer identity(Application who) {
    String state =
        Steps.step(
            "Start the identity check",
            Activities.General.class,
            steps -> steps.startIdentityCheck(who.customerId, who.name, who.documents));
    for (int reminder = 0; reminder <= who.reminders; reminder++) {
      Duration patience = Policy.seconds(who.reminderSeconds);
      Inbox.Message answer = inbox.receive("identity", patience, "Wait for the identity check (" + state + ")");
      if (answer != null) {
        return ((Number) answer.data.get("match")).intValue();
      }
      if (reminder < who.reminders) {
        String text = "Reminder " + (reminder + 1) + ": please upload your documents";
        Steps.step(
            "Loop: reminder " + (reminder + 1) + " of " + who.reminders,
            Activities.General.class,
            steps -> steps.tellCustomer(who.customerId, text));
      }
    }
    return null;
  }

  /** Let a person decide about an unclear identity. */
  private boolean reviewed(Application who, int match) {
    stage = "waiting for a review";
    String choice =
        human.ask(
            "The identity check of " + who.name + " is a " + match + "% match. Accept?",
            Arrays.asList("accept", "decline"),
            Policy.seconds(who.reviewSeconds),
            "decline");
    return choice.equals("accept");
  }

  /** Close the record and say so. */
  private OnboardingResult decline(Application who, String why) {
    Steps.step(
        "Close the customer record", Activities.General.class, steps -> steps.setCustomer(who.customerId, "closed"));
    Steps.step(
        "Tell the applicant",
        Activities.General.class,
        steps -> steps.tellCustomer(who.customerId, "We cannot open an account for you"));
    stage = "declined";
    return new OnboardingResult(who.customerId, "declined", why);
  }

  @Override
  public void message(Inbox.Message message) {
    inbox.keep(message);
  }

  @Override
  public String stage() {
    return stage;
  }
}
