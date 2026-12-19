/*
 * The steps of the business processes: each is one call to one system. `business/activities.py` in Java.
 *
 * They are grouped by the worker that may run them. A step that another system refuses fails at once, with that
 * system's reason; any other failure is tried again.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package business;

import business.Shared.Line;
import io.temporal.failure.ApplicationFailure;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** What a Java worker runs for each step, by the kind of worker. */
public final class ActivitiesImpl {
  private ActivitiesImpl() {}

  /** Make the JSON body of a request from names and values, in the order given. */
  private static Map<String, Object> body(Object... namesAndValues) {
    Map<String, Object> body = new LinkedHashMap<>();
    for (int at = 0; at < namesAndValues.length; at += 2) {
      body.put((String) namesAndValues[at], namesAndValues[at + 1]);
    }
    return body;
  }

  /** Send a request whose idempotency key names this step of this run, to a system that needs no API key. */
  private static Map<String, Object> post(String system, String path, Map<String, Object> body) {
    return Systems.call(system, "POST", path, body, "", "");
  }

  /** What any worker may run. */
  public static final class General implements Activities.General {
    /** Make the steps, for a worker to register. */
    public General() {}

    @Override
    public int reserveStock(String orderId, List<Line> lines) {
      List<Map<String, Object>> wanted = new ArrayList<>();
      for (Line line : lines) {
        wanted.add(body("item", line.item, "quantity", line.quantity));
      }
      Map<String, Object> answer = post("inventory", "/reservations", body("reference", orderId, "lines", wanted));
      return ((Number) answer.get("reserved")).intValue();
    }

    @Override
    public int releaseStock(String orderId) {
      return ((Number) post("inventory", "/releases", body("reference", orderId)).get("released")).intValue();
    }

    @Override
    public String bookParcel(String orderId, String address, double seconds) {
      Map<String, Object> parcel = body("reference", orderId, "address", address, "seconds", seconds);
      return String.valueOf(post("shipping", "/parcels", parcel).get("tracking"));
    }

    @Override
    public String findParcel(String orderId) {
      return String.valueOf(Systems.call("shipping", "GET", "/parcels/" + orderId, null, "", "").get("state"));
    }

    @Override
    public String openCustomer(String customerId, String name) {
      return String.valueOf(post("customers", "/customers", body("reference", customerId, "name", name)).get("state"));
    }

    @Override
    public String setCustomer(String customerId, String state) {
      return String.valueOf(post("customers", "/changes", body("reference", customerId, "state", state)).get("state"));
    }

    @Override
    public String startIdentityCheck(String customerId, String name, boolean documents) {
      Map<String, Object> check = body("reference", customerId, "name", name, "documents", documents);
      return String.valueOf(post("identity", "/checks", check).get("state"));
    }

    @Override
    public boolean onSanctionsList(String customerId, String name) {
      Object listed = post("identity", "/screenings", body("reference", customerId, "name", name)).get("listed");
      return Boolean.TRUE.equals(listed);
    }

    @Override
    public Void tellCustomer(String reference, String text) {
      post("notices", "/notices", body("reference", reference, "text", text));
      return null;
    }
  }

  /** What the payments worker runs. */
  public static final class Payments implements Activities.Payments {
    /** Make the steps, for a worker to register. */
    public Payments() {}

    /**
     * Read the payment provider's key, which only the payments worker has.
     *
     * @return The key.
     */
    private static String paymentsKey() {
      String key = System.getenv("PAYMENTS_KEY");
      if (key == null) {
        // The failure Python has for a variable that is not set: it is tried again, until somebody sets it.
        throw ApplicationFailure.newFailure(Shared.repr("PAYMENTS_KEY"), "KeyError");
      }
      return key;
    }

    @Override
    public String chargeCard(String process, String reference, double amount, String card) {
      Map<String, Object> charge = body("process", process, "reference", reference, "amount", amount, "card", card);
      Map<String, Object> answer =
          Systems.call("payments", "POST", "/charges", charge, "charge " + reference, paymentsKey());
      return String.valueOf(answer.get("charge"));
    }

    @Override
    public Void refundCard(String reference) {
      Map<String, Object> refund = body("reference", reference);
      Systems.call("payments", "POST", "/refunds", refund, "refund " + reference, paymentsKey());
      return null;
    }
  }

  /** What the finance worker runs. */
  public static final class Finance implements Activities.Finance {
    /** Make the steps, for a worker to register. */
    public Finance() {}

    @Override
    public String postDocument(String process, String reference, String kind, double amount) {
      Map<String, Object> document = body("process", process, "reference", reference, "kind", kind, "amount", amount);
      return String.valueOf(post("ledger", "/documents", document, kind + " " + reference).get("document"));
    }
  }

  /** Send a request with an idempotency key of its own, to a system that needs no API key. */
  private static Map<String, Object> post(String system, String path, Map<String, Object> body, String key) {
    return Systems.call(system, "POST", path, body, key, "");
  }
}
