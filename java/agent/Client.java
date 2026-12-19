/*
 * Talk to the running harnesses: ask one for work, read what it wrote, stop it. The part of `agent/client.py` that a
 * step uses, in Java.
 *
 * `connectTo` gives the right client for a harness. Both have the same methods: OpenCode's talks to its own API, and
 * the other one to `agent/runner.py`, which starts the harnesses that are programs. The harnesses themselves are the
 * ones Python's workers use: one `python -m agent.harness` serves the workers of both languages.
 *
 * What only the chat page asks a harness (the context it has loaded, the tools that wait for a person) is not here.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import agent.Shared.Answer;
import agent.Shared.Post;
import com.fasterxml.jackson.core.JsonProcessingException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The clients of the harnesses. */
public final class Client {
  /** OpenCode insists on a password. What protects its API is the socket file, which only this user can open. */
  public static final String API_PASSWORD = "harness";

  /** What OpenCode calls the place its models come from: the gateway. */
  public static final String PROVIDER = "server";

  /** Where the workspaces are, as the harness's sandbox sees them. */
  public static final String WORK = "/work";

  private Client() {}

  /** The harness refused a request. */
  public static final class HarnessError extends RuntimeException {
    private static final long serialVersionUID = 1L;

    HarnessError(String message) {
      super(message);
    }
  }

  /** A running harness, through its socket file. */
  public interface Harness {
    /**
     * Make the post's conversation and its workspace, if they are not there yet, and choose its model.
     *
     * @param post The post whose conversation is needed.
     */
    void open(Post post);

    /**
     * Do one named piece of work, one turn or one whole post, and return the report when it is over.
     *
     * <p>Asking twice for the same name does the work once: the second caller gets the same report.
     *
     * @param post The post being answered.
     * @param name The work's name, such as the number of the turn.
     * @param answers What a person decided since the last piece of work.
     * @return How it ended, what was used, and the context.
     */
    Map<String, Object> run(Post post, String name, List<Answer> answers);

    /**
     * Read what the model has written since a post. A conversation the harness does not know has none.
     *
     * @param session The conversation's id in the harness.
     * @param messageId The post's message. Without one, the newest post counts.
     * @return One message for each turn, oldest first, unfinished text included.
     */
    List<Map<String, Object>> written(String session, String messageId);

    /**
     * Interrupt the agent.
     *
     * @param post The post that is being answered.
     */
    void stop(Post post);
  }

  /**
   * Prepare a connection to a harness. Nothing is sent yet.
   *
   * @param harnessId The harness. Empty for the one that comes with the project.
   * @param waiting What to do twice a second while an answer is awaited: a step says that it is alive.
   * @return Its client.
   */
  public static Harness connectTo(String harnessId, Runnable waiting) {
    boolean ours = harnessId == null || harnessId.isEmpty() || harnessId.equals(Shared.OPENCODE_ID);
    return ours ? new OpenCode(waiting) : new Runner(harnessId, waiting);
  }

  /** What both clients do the same way: one request through a socket file. */
  private abstract static class Connected implements Harness {
    private final Path socket;
    private final String login;
    final Runnable waiting;

    Connected(Path socket, String login, Runnable waiting) {
      this.socket = socket;
      this.login = login;
      this.waiting = waiting;
    }

    /** Ask for something, and return the answer whatever its status. */
    Http.Response get(String path) {
      return Http.throughSocket(socket, "GET", path, null, login, waiting);
    }

    /** Send JSON, and return the answer whatever its status. */
    Http.Response send(String path, Object body) {
      return Http.throughSocket(socket, "POST", path, json(body == null ? new LinkedHashMap<>() : body), login,
          waiting);
    }

    /**
     * Send one request to the harness.
     *
     * @param path The path on the harness's server.
     * @param body The JSON body, if any.
     * @return The answer's JSON, or null when it is empty.
     * @throws HarnessError The harness answered with an error.
     */
    Object post(String path, Object body) {
      Http.Response reply = send(path, body);
      if (reply.isError()) {
        throw new HarnessError(reply.status + " from " + path + ": " + Text.first(reply.text(), 300));
      }
      return reply.body.length == 0 ? null : read(reply);
    }
  }

  /** OpenCode, through its own API and the methods that our hooks add to it. */
  private static final class OpenCode extends Connected {
    OpenCode(Runnable waiting) {
      super(Shared.HARNESS_SOCKET, "opencode:" + API_PASSWORD, waiting);
    }

    /**
     * {@inheritDoc}
     *
     * <p>The workspace is the agent's working directory: its tools start there, and OpenCode names it to the model in
     * every context. The label tells the hooks which view the conversation is in.
     */
    @Override
    public void open(Post post) {
      try {
        Files.createDirectories(post.workspace());
      } catch (IOException failed) {
        throw new UncheckedIOException(failed);
      }
      Map<String, Object> session = new LinkedHashMap<>();
      session.put("id", post.session());
      session.put("title", post.session());
      session.put("location", Collections.singletonMap("directory", WORK + "/" + post.workspace().getFileName()));
      session.put("metadata", Collections.singletonMap("temporal", post.view.equals(Shared.INSIDE) ? "turn" : "post"));
      post("/api/session", session);
      if (!post.model.isEmpty()) {
        use(post.session(), post.model);
      }
    }

    /** Let a conversation go on with another model, from its next call on. What was said so far stays. */
    private void use(String session, String model) {
      Map<String, Object> now = Text.map(session(session).get("model"));
      if (!model.equals(now.get("id"))) {
        Map<String, Object> chosen = new LinkedHashMap<>();
        chosen.put("id", model);
        chosen.put("providerID", PROVIDER);
        post("/api/session/" + session + "/model", Collections.singletonMap("model", chosen));
      }
    }

    /** Read a conversation as the harness has it. */
    private Map<String, Object> session(String session) {
      return Text.map(Text.map(read(get("/api/session/" + session).orRaise())).get("data"));
    }

    @Override
    public Map<String, Object> run(Post post, String name, List<Answer> answers) {
      List<String> answered = new ArrayList<>();
      for (Answer answer : answers) {
        answer(post.session(), answer);
        answered.add(answer.id());
      }
      Map<String, Object> work = new LinkedHashMap<>();
      work.put("sessionID", post.session());
      work.put("name", name);
      work.put("messageID", post.messageId());
      work.put("text", post.prompt());
      work.put("answered", answered);
      return hooks("run", work);
    }

    /**
     * Call one of the methods the hooks add to the harness ({@code agent/opencode/plugins/temporal.ts}).
     *
     * <p>The harness loads its hooks once for each workspace, so a call names the conversation's.
     */
    private Map<String, Object> hooks(String method, Map<String, Object> body) {
      Object directory = Text.map(session(String.valueOf(body.get("sessionID"))).get("location")).get("directory");
      String path = "/api/rpc/temporal/" + method + "?location[directory]=" + directory;
      while (true) {
        try {
          return Text.map(Text.map(post(path, Collections.singletonMap("input", body))).get("output"));
        } catch (HarnessError error) {
          if (!error.getMessage().contains("rpc.unavailable")) {
            throw error;
          }
          pause(); // the harness has just started, and its hooks are still loading
        }
      }
    }

    private void pause() {
      waiting.run();
      try {
        Thread.sleep(200);
      } catch (InterruptedException stopped) {
        Thread.currentThread().interrupt();
        throw new HarnessError("the wait for the harness's hooks was cut off");
      }
    }

    /** Give the agent a person's decision. An earlier attempt may have done it already. */
    private void answer(String session, Answer answer) {
      Map<String, Object> decision = new LinkedHashMap<>();
      decision.put("decision", answer.approved() ? "once" : "reject");
      if (!answer.approved()) {
        decision.put("message", Shared.DECLINED);
      }
      Http.Response reply = send("/api/session/" + session + "/permission/" + answer.id() + "/reply", decision);
      if (reply.status != 404) {
        reply.orRaise();
      }
    }

    @Override
    public List<Map<String, Object>> written(String session, String messageId) {
      Http.Response reply = get("/api/session/" + session + "/message?limit=200");
      List<Map<String, Object>> messages = new ArrayList<>();
      if (reply.status == 404) {
        return messages;
      }
      for (Object each : Text.list(Text.map(read(reply.orRaise())).get("data"))) { // newest first
        Map<String, Object> message = Text.map(each);
        boolean asked = "user".equals(message.get("type")) && messageId.isEmpty();
        if (messageId.equals(message.get("id")) || asked) {
          break;
        }
        if ("assistant".equals(message.get("type"))) {
          messages.add(message);
        }
      }
      Collections.reverse(messages);
      return messages;
    }

    @Override
    public void stop(Post post) {
      post("/api/session/" + post.session() + "/interrupt", null);
    }
  }

  /** A harness that is a program: Codex, Cline or Antigravity, through {@code agent/runner.py}. */
  private static final class Runner extends Connected {
    private final String harness;

    Runner(String harnessId, Runnable waiting) {
      super(Shared.RUNNER_SOCKET, null, waiting);
      this.harness = harnessId;
    }

    /** Nothing to do: the first piece of work makes the conversation and its workspace. */
    @Override
    public void open(Post post) {}

    @Override
    public Map<String, Object> run(Post post, String name, List<Answer> answers) {
      Map<String, Object> work = new LinkedHashMap<>();
      work.put("post", post);
      work.put("name", name);
      work.put("answers", answers);
      return Text.map(post("/run", work));
    }

    @Override
    public List<Map<String, Object>> written(String session, String messageId) {
      String path = "/" + harness + "/" + session + "?message_id=" + encoded(messageId);
      List<Map<String, Object>> messages = new ArrayList<>();
      for (Object message : Text.list(Text.map(read(get(path).orRaise())).get("messages"))) {
        messages.add(Text.map(message));
      }
      return messages;
    }

    @Override
    public void stop(Post post) {
      Map<String, Object> which = new LinkedHashMap<>();
      which.put("session", post.session());
      which.put("harness", harness);
      post("/stop", which);
    }
  }

  private static String encoded(String text) {
    try {
      return URLEncoder.encode(text, "UTF-8");
    } catch (UnsupportedEncodingException impossible) {
      throw new IllegalStateException(impossible);
    }
  }

  /** Write a request's body. A post and an answer are written with the names they have in Python. */
  private static String json(Object body) {
    try {
      return Shared.JSON.writeValueAsString(body);
    } catch (JsonProcessingException failed) {
      throw new IllegalArgumentException(failed);
    }
  }

  private static Object read(Http.Response reply) {
    try {
      return Shared.JSON.readValue(reply.body, Object.class);
    } catch (IOException wrong) {
      throw new HarnessError("the answer of " + reply.url + " is not JSON: " + wrong.getMessage());
    }
  }
}
