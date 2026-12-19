/*
 * The names of the steps of a trial request: the activities of `n8n/activities.py`, under the names Python gives them.
 *
 * The workflow calls a step through this interface; `ActivitiesImpl` is what a Java worker runs for it. Because the
 * names are Python's, a Python worker's steps answer a Java workflow, and these answer a Python workflow.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import n8n.Shared.TrialRequest;

/** The steps of a trial request: each is one call to one service, the call an n8n node used to make. */
@ActivityInterface
public interface Activities {
  /**
   * Open the customer's record.
   *
   * @param trial The request.
   * @return The record's state.
   */
  @ActivityMethod(name = "open_customer_record")
  String openCustomerRecord(TrialRequest trial);

  /**
   * Reserve the device in the warehouse.
   *
   * @param trial The request.
   * @return How many devices are reserved for it.
   */
  @ActivityMethod(name = "reserve_device")
  int reserveDevice(TrialRequest trial);

  /**
   * Tell the account manager about a valuable trial.
   *
   * @param trial The request.
   * @return Nothing. It is {@code Void}, not {@code void}, so that one empty value is recorded, as Python records one.
   */
  @ActivityMethod(name = "tell_account_manager")
  Void tellAccountManager(TrialRequest trial);

  /**
   * Tell the customer that the device is on its way.
   *
   * @param trial The request.
   * @return Nothing, recorded as one empty value.
   */
  @ActivityMethod(name = "tell_the_customer")
  Void tellTheCustomer(TrialRequest trial);
}
