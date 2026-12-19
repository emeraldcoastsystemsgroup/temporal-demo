/*
 * The name of the onboarding workflow, what a client may send it and ask it, and its result: those of
 * `business/onboarding.py`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import blocks.AsksAPerson;
import blocks.TakesMessages;
import business.Shared.Application;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * One application, from the form to an active customer.
 *
 * <p>The identity provider answers through the shared signal {@code message} (from {@code TakesMessages}). A person
 * reviews an
 * unclear identity through the shared query {@code awaiting} and update {@code decide} (from {@code AsksAPerson}). The
 * query {@code stage}
 * reads where the application is.
 */
@WorkflowInterface
public interface OnboardingWorkflow extends AsksAPerson, TakesMessages {
  /**
   * Check the applicant, decide, and open or close the record.
   *
   * @param who The applicant.
   * @return Whether the applicant became a customer, and why.
   */
  @WorkflowMethod(name = "OnboardingWorkflow")
  OnboardingResult run(Application who);

  /**
   * Where the application is now, in words.
   *
   * @return The stage.
   */
  @QueryMethod(name = "stage")
  String stage();

  /** How an application ended: customer or declined, and why. */
  final class OnboardingResult {
    /** The applicant's id. */
    public String customerId;

    /** {@code customer} or {@code declined}. */
    public String state;

    /** Why the applicant was declined. Empty for a customer. */
    public String reason = "";

    /** Make an empty result, for the converter to fill. */
    public OnboardingResult() {}

    /**
     * Make a result.
     *
     * @param customerId The applicant's id.
     * @param state {@code customer} or {@code declined}.
     * @param reason Why the applicant was declined, or empty.
     */
    public OnboardingResult(String customerId, String state, String reason) {
      this.customerId = customerId;
      this.state = state;
      this.reason = reason;
    }
  }
}
