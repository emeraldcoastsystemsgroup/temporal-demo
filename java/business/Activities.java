/*
 * The names of the steps of the business processes: the activities of `business/activities.py`, under the names
 * Python gives them. Each is one call to one system.
 *
 * They are grouped by the worker that may run them, as `BY_QUEUE` groups them in Python: a worker offers the steps of
 * one group, and a workflow asks for a step on the task queue of the group it is in (see `Steps`). Because the names
 * are Python's, a Python worker's steps answer a Java workflow, and these answer a Python workflow.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import business.Shared.Line;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import java.util.List;

/**
 * The steps, by the kind of worker that offers them.
 *
 * <p>A step that returns nothing is declared {@code Void}, not {@code void}, and returns null: Python records one empty
 * value for
 * such a step, and so must Java.
 */
public final class Activities {
  private Activities() {}

  /** The steps any worker may run: they need no key and reach systems inside the cluster. */
  @ActivityInterface
  public interface General {
    /**
     * Set the items aside in the warehouse: all of them, or none.
     *
     * @param orderId The order the items are for.
     * @param lines The items and how many of each.
     * @return How many items were set aside.
     */
    @ActivityMethod(name = "reserve_stock")
    int reserveStock(String orderId, List<Line> lines);

    /**
     * Put the items of an order back.
     *
     * @param orderId The order whose items go back.
     * @return How many items went back.
     */
    @ActivityMethod(name = "release_stock")
    int releaseStock(String orderId);

    /**
     * Book the carrier.
     *
     * @param orderId The order to ship.
     * @param address Where it goes.
     * @param seconds How long the delivery takes in this demonstration.
     * @return The tracking number.
     */
    @ActivityMethod(name = "book_parcel")
    String bookParcel(String orderId, String address, double seconds);

    /**
     * Ask the carrier where a parcel is, when its message has not come.
     *
     * @param orderId The order that was shipped.
     * @return The parcel's state.
     */
    @ActivityMethod(name = "find_parcel")
    String findParcel(String orderId);

    /**
     * Open a customer record that waits to be activated.
     *
     * @param customerId The new customer's id.
     * @param name The customer's name.
     * @return The record's state.
     */
    @ActivityMethod(name = "open_customer")
    String openCustomer(String customerId, String name);

    /**
     * Change a customer's state or plan.
     *
     * @param customerId The customer to change.
     * @param state The new state or plan.
     * @return The record's state after the change.
     */
    @ActivityMethod(name = "set_customer")
    String setCustomer(String customerId, String state);

    /**
     * Ask the identity provider for a check. Its answer comes later, as a message.
     *
     * @param customerId The applicant.
     * @param name The applicant's name.
     * @param documents Whether the applicant has sent the documents.
     * @return The check's state.
     */
    @ActivityMethod(name = "start_identity_check")
    String startIdentityCheck(String customerId, String name, boolean documents);

    /**
     * Say whether the name is on the sanctions list.
     *
     * @param customerId The applicant.
     * @param name The name to look up.
     * @return True when the name is on the list.
     */
    @ActivityMethod(name = "on_sanctions_list")
    boolean onSanctionsList(String customerId, String name);

    /**
     * Write to the customer.
     *
     * @param reference The process the message is about.
     * @param text What to say.
     * @return Nothing: see the note on {@code Void} above.
     */
    @ActivityMethod(name = "tell_customer")
    Void tellCustomer(String reference, String text);
  }

  /** The steps of the payments worker, the only one that has the payment provider's key. */
  @ActivityInterface
  public interface Payments {
    /**
     * Take an amount from a card, once for each reference.
     *
     * @param process The business process that pays.
     * @param reference What is paid for. The provider charges each reference once.
     * @param amount The amount in dollars.
     * @param card The card to charge.
     * @return The charge's id.
     */
    @ActivityMethod(name = "charge_card")
    String chargeCard(String process, String reference, double amount, String card);

    /**
     * Give a payment back.
     *
     * @param reference The reference that was charged.
     * @return Nothing.
     */
    @ActivityMethod(name = "refund_card")
    Void refundCard(String reference);
  }

  /** The step of the finance worker, the only one that can reach the finance system. */
  @ActivityInterface
  public interface Finance {
    /**
     * Post an invoice, or a customer's master record, in the finance system.
     *
     * @param process The business process the document belongs to.
     * @param reference The document's own reference. The finance system posts each reference once.
     * @param kind {@code invoice} or {@code customer}.
     * @param amount The amount in dollars.
     * @return The document number.
     */
    @ActivityMethod(name = "post_document")
    String postDocument(String process, String reference, String kind, double amount);
  }
}
