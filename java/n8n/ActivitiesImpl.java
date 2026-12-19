/*
 * The steps of a trial request, as a Java worker runs them: `n8n/activities.py` in Java.
 *
 * Each call carries the idempotency key the n8n workflow gave it, {@code <reference> record} and so on, so a step that
 * is tried again, or a request that is started twice, does its work once.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package n8n;

import business.Systems;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import n8n.Shared.TrialRequest;

/** What a Java worker runs for each step of a trial request. */
public final class ActivitiesImpl implements Activities {
  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  @Override
  public String openCustomerRecord(TrialRequest trial) {
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("reference", trial.reference);
    body.put("name", trial.name);
    return String.valueOf(post("customers", "/customers", body, trial.reference + " record").get("state"));
  }

  @Override
  public int reserveDevice(TrialRequest trial) {
    Map<String, Object> line = new LinkedHashMap<>();
    line.put("item", trial.item);
    line.put("quantity", 1);
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("reference", trial.reference);
    body.put("lines", Collections.singletonList(line));
    Object reserved = post("inventory", "/reservations", body, trial.reference + " reserve").get("reserved");
    return ((Number) reserved).intValue();
  }

  @Override
  public Void tellAccountManager(TrialRequest trial) {
    notice(trial.reference, "Account manager: trial for " + trial.name, trial.reference + " manager");
    return null;
  }

  @Override
  public Void tellTheCustomer(TrialRequest trial) {
    notice(trial.reference, "Your trial device is on its way", trial.reference + " customer");
    return null;
  }

  /** Send a notice about a trial. */
  private static void notice(String reference, String text, String key) {
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("reference", reference);
    body.put("text", text);
    post("notices", "/notices", body, key);
  }

  /** Make one call to one service, under an idempotency key. */
  private static Map<String, Object> post(String system, String path, Map<String, Object> body, String key) {
    return Systems.call(system, "POST", path, body, key, "");
  }
}
