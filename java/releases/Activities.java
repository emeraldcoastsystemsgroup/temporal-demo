/*
 * The names of an invoice's steps: the activities of `releases/activities.py`, under the names Python gives them.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package releases;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import releases.Shared.Invoice;

/** The steps of an invoice that touch the outside world. */
@ActivityInterface
public interface Activities {
  /**
   * Send the invoice to the customer.
   *
   * @param invoice The invoice to send.
   * @return {@code sent}.
   */
  @ActivityMethod(name = "send_invoice")
  String sendInvoice(Invoice invoice);

  /**
   * Offer 2% off for paying early. Only version 2 of the process does this.
   *
   * @param invoice The invoice to discount.
   * @return What was offered, in words.
   */
  @ActivityMethod(name = "offer_early_discount")
  String offerEarlyDiscount(Invoice invoice);

  /**
   * Take the payment.
   *
   * @param invoice The invoice to collect.
   * @return {@code paid}.
   */
  @ActivityMethod(name = "collect_payment")
  String collectPayment(Invoice invoice);
}
