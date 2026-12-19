/*
 * The steps of one statement: `batch/activities.py` in Java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package batch;

import batch.Shared.Statement;
import blocks.Store;
import blocks.Work;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** What a Java worker on the statements task queue runs for each step. */
public final class ActivitiesImpl implements Activities {
  /** Make the steps, for a worker to register. */
  public ActivitiesImpl() {}

  @Override
  public String renderStatement(Statement statement) {
    Work.work(statement.stepSeconds);
    return statement.batchId + "/statement-" + statement.number + ".pdf";
  }

  @Override
  public String sendStatement(Statement statement, String document) {
    Work.work(statement.stepSeconds);
    boolean fresh =
        Store.update(
            Shared.MAILBOX,
            mailbox -> {
              // Record the request, and say whether this document is new.
              Map<String, Object> batch = batch(mailbox, statement.batchId);
              if (batch == null) {
                batch = new LinkedHashMap<>();
                batch.put("requests", 0);
                batch.put("sent", new ArrayList<Object>());
                mailbox.put(statement.batchId, batch);
              }
              batch.put("requests", ((Number) batch.get("requests")).longValue() + 1);
              List<Object> sent = sent(batch);
              for (Object number : sent) {
                if (((Number) number).longValue() == statement.number) {
                  return false;
                }
              }
              sent.add(statement.number);
              return true;
            });
    return fresh ? "sent" : "already sent";
  }

  /**
   * Count what the mail service received for one batch: requests, and distinct statements sent.
   *
   * @param batchId The batch to count.
   * @return The number of requests under {@code requests}, and of distinct statements sent under {@code sent}.
   */
  public static Map<String, Integer> mailbox(String batchId) {
    Map<String, Object> batch = batch(Store.read(Shared.MAILBOX), batchId);
    Map<String, Integer> counted = new LinkedHashMap<>();
    counted.put("requests", batch == null ? 0 : ((Number) batch.get("requests")).intValue());
    counted.put("sent", batch == null ? 0 : sent(batch).size());
    return counted;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> batch(Map<String, Object> mailbox, String batchId) {
    return (Map<String, Object>) mailbox.get(batchId);
  }

  @SuppressWarnings("unchecked")
  private static List<Object> sent(Map<String, Object> batch) {
    return (List<Object>) batch.get("sent");
  }
}
