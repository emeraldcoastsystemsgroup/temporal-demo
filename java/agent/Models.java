/*
 * The models the agent can use: where each one is, which one is the default, and how to ask one a question.
 * The part of `agent/models.py` that a step calls, in Java.
 *
 * `python/agent/providers.toml` knows the places that speak the chat-completions API. `.env` says which of them are
 * used, with which models and keys. The default is `AGENT_MODEL`, or the first model, until a person or the monthly
 * check (`Tune`) chooses another; that choice is kept in `default-model.json` in the state folder, which both
 * languages read.
 *
 * Asking a server what it has is only done for the pages, which do that in Python.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
package agent;

import blocks.Settings;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.dataformat.toml.TomlMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** The list of models, the default among them, and one question to one of them. */
public final class Models {
  /** The file that describes the places a model can come from. The Python reads the same one. */
  public static final Path PROVIDERS_FILE =
      Settings.ROOT.resolve("python").resolve("agent").resolve("providers.toml");

  /** Between a model's own name and what people call it: {@code local-model as Llama 3.3 70B}. */
  public static final String CALLED = " as ";

  /** How long a streamed answer's connection may take to open, in seconds, as Python's client allows. */
  public static final int CONNECT_SECONDS = 5;

  /** How long a model may take to answer one of the application's own small questions, in seconds. */
  public static final int ASK_SECONDS = 25;

  /** Every place a model can come from. It is read once. */
  private static List<Provider> places;

  private Models() {}

  /** Something about the models that a step cannot go on with. {@code kind} is the name of the error Python raises. */
  public static final class Problem extends RuntimeException {
    /** The version of the class's serialized form. */
    private static final long serialVersionUID = 1L;

    /** The name of the error Python raises. */
    private final String kind;

    Problem(String kind, String message) {
      super(message);
      this.kind = kind;
    }

    /**
     * Name the error Python raises for it.
     *
     * @return {@code LookupError}, {@code ConnectionError}, {@code ValueError}, {@code KeyError} or {@code TypeError}.
     */
    public String kind() {
      return kind;
    }
  }

  /** A place models come from. {@code providers.toml} explains each field. */
  public static final class Provider {
    /** Its short name, which begins the names of its settings. */
    public String id = "";

    /** What people call it. */
    public String label = "";

    /** The address of its API, unless a setting names another. */
    public String url = "";

    /** Whether it needs a key. */
    public boolean key = true;

    /** Whether it runs on this computer. */
    public boolean local;

    /** Other settings that can hold its key. */
    public List<String> also = new ArrayList<>();

    /** Models the pages suggest for it. */
    public List<String> suggests = new ArrayList<>();

    /** Whether it insists on signed tool calls. */
    public boolean signed;

    /** Whether it takes settings for the chat template. */
    public boolean template;

    /** Make an empty one, for its fields to be filled. */
    public Provider() {}

    /**
     * Name one of its settings.
     *
     * @param what {@code API_KEY}, {@code MODELS}, {@code URL} or {@code READS}.
     * @return The setting's name, such as {@code GROQ_API_KEY}.
     */
    public String nameOf(String what) {
      return fieldSetting(id, what);
    }

    /**
     * Make a model from its entry in {@code .env}.
     *
     * @param entry The name its server knows it by, and after {@code as} what people call it.
     * @return The model.
     */
    public Model model(String entry) {
      int called = entry.indexOf(CALLED);
      String served = called < 0 ? entry : entry.substring(0, called);
      String given = called < 0 ? "" : entry.substring(called + CALLED.length());
      String last = served.substring(served.lastIndexOf('/') + 1);
      String plain = last.contains(":") ? last.substring(0, last.indexOf(':')) : last;
      int reads = Integer.parseInt(Text.strip(Settings.setting(nameOf("READS"), "0")));
      Model made = new Model();
      made.id = local ? served : id + "/" + served;
      made.label = !given.isEmpty() ? given : local ? served : plain;
      made.url = Settings.setting(nameOf("URL"), url).replaceAll("/+$", "");
      made.reads = reads != 0 ? Integer.valueOf(reads) : null;
      made.price = local ? Arrays.asList(0.0, 0.0) : null;
      made.served = served;
      made.provider = this;
      return made;
    }
  }

  /** One model and the server it is on. Its key is looked up when it is needed, and is never part of it. */
  public static final class Model {
    /** Its id in this application: the name its server knows, after the provider's id unless it is local. */
    public String id = "";

    /** What people call it. */
    public String label = "";

    /** The address of its server. */
    public String url = "";

    /** Where it comes from. */
    public Provider provider;

    /** The name its server knows it by. */
    public String served = "";

    /** The most tokens it can read, if that is known. */
    public Integer reads;

    /** Whether its server answers. Only the pages find that out. */
    public boolean up = true;

    /** The dollars for a million tokens read, and written, if that is known. Nothing on this computer. */
    public List<Double> price;

    /** Make an empty one, for its fields to be filled. */
    public Model() {}

    /**
     * Give what the pages call it. One on somebody else's computer says whose.
     *
     * @return The name.
     */
    public String name() {
      return provider.local ? label : label + " on " + provider.label;
    }

    /**
     * Give what its server wants to see with every request.
     *
     * @return The headers: its key, when it has one.
     */
    public Map<String, String> headers() {
      String secret = Settings.setting(provider.nameOf("API_KEY"), "");
      Map<String, String> headers = new LinkedHashMap<>();
      if (!secret.isEmpty()) {
        headers.put("Authorization", "Bearer " + secret);
      }
      return headers;
    }

    /**
     * Address a request to this model, in the form its server accepts.
     *
     * @param request A chat-completions request, made for any model.
     * @return The same request with this model's name. The messages and tools stay as they are, except that a server
     *     that insists on signed tool calls gets a stand-in for the ones another model made.
     */
    public Map<String, Object> prepared(Map<String, Object> request) {
      Map<String, Object> ready = new LinkedHashMap<>(request);
      ready.put("model", served);
      if (!provider.template) {
        ready.remove("chat_template_kwargs");
      }
      if (provider.signed) {
        List<Object> messages = Text.list(copy(request.get("messages")));
        for (Object message : messages) {
          for (Object call : Text.list(Text.map(message).get("tool_calls"))) {
            Text.map(call).putIfAbsent("extra_content", standInSignature());
          }
        }
        ready.put("messages", messages);
      }
      return ready;
    }
  }

  /**
   * Make what Google's API wants to see on a tool call that another model made, so that a conversation can move to
   * Gemini.
   *
   * @return The stand-in for a signature.
   */
  public static Map<String, Object> standInSignature() {
    Map<String, Object> google = new LinkedHashMap<>();
    google.put("thought_signature", "skip_thought_signature_validator");
    Map<String, Object> signature = new LinkedHashMap<>();
    signature.put("google", google);
    return signature;
  }

  /**
   * List every place a model can come from, used or not.
   *
   * @return The places in {@code providers.toml}.
   */
  public static synchronized List<Provider> providers() {
    if (places != null) {
      return places;
    }
    List<Provider> found = new ArrayList<>();
    Object described;
    try {
      described = new TomlMapper().readValue(PROVIDERS_FILE.toFile(), Object.class);
    } catch (IOException unreadable) {
      throw new UncheckedIOException(unreadable);
    }
    for (Object each : Text.list(Text.map(described).get("provider"))) {
      Map<String, Object> entry = Text.map(each);
      Provider provider = new Provider();
      provider.id = text(entry, "id");
      provider.label = text(entry, "label");
      provider.url = text(entry, "url");
      provider.key = !entry.containsKey("key") || Boolean.TRUE.equals(entry.get("key"));
      provider.local = Boolean.TRUE.equals(entry.get("local"));
      provider.also = texts(entry.get("also"));
      provider.suggests = texts(entry.get("suggests"));
      provider.signed = Boolean.TRUE.equals(entry.get("signed"));
      provider.template = Boolean.TRUE.equals(entry.get("template"));
      found.add(provider);
    }
    places = Collections.unmodifiableList(found);
    return places;
  }

  /**
   * List the models that {@code .env} switches on, the local ones first.
   *
   * @return The models. A provider that needs a key and has none is left out.
   */
  public static List<Model> offered() {
    List<Model> found = new ArrayList<>();
    for (Provider provider : providers()) {
      if (provider.key && Settings.setting(provider.nameOf("API_KEY"), "").isEmpty()) {
        continue;
      }
      for (String entry : listed(provider.nameOf("MODELS"))) {
        found.add(provider.model(entry));
      }
    }
    return found;
  }

  /**
   * List the models that the monthly check may use: the ones {@code AGENT_CHECK_MODELS} names, else the local ones.
   *
   * <p>The check runs by itself, so it must not use up a key that somebody pays for unless a person says so.
   *
   * @return The models.
   */
  public static List<Model> checked() {
    List<String> named = listed("AGENT_CHECK_MODELS");
    List<Model> found = new ArrayList<>();
    for (Model model : offered()) {
      if (named.isEmpty() ? model.provider.local : named.contains(model.id)) {
        found.add(model);
      }
    }
    return found;
  }

  /**
   * Find a model by its id.
   *
   * @param modelId The model's id. Empty for the default.
   * @return The model.
   * @throws Problem It is not switched on (a {@code LookupError} in Python).
   */
  public static Model find(String modelId) {
    String wanted = modelId == null || modelId.isEmpty() ? Text.str(defaultChoice().get("model")) : modelId;
    for (Model model : offered()) {
      if (model.id.equals(wanted)) {
        return model;
      }
    }
    throw new Problem(
        "LookupError", wanted.isEmpty() ? "no model is switched on; see .env.example" : "there is no model " + wanted);
  }

  /**
   * Read which model new conversations use, and why.
   *
   * @return The model's id, the reason, and when it was chosen. Without a choice, {@code AGENT_MODEL} or the first
   * model.
   */
  public static Map<String, Object> defaultChoice() {
    List<String> known = new ArrayList<>();
    for (Model model : offered()) {
      known.add(model.id);
    }
    Map<String, Object> choice = new LinkedHashMap<>();
    try {
      choice = Text.map(Text.parse(new String(Files.readAllBytes(choiceFile()), StandardCharsets.UTF_8)));
    } catch (IOException | Text.NotJson nothingChosen) {
      // No file, or one that cannot be read, means that nobody has chosen.
    }
    if (known.contains(choice.get("model"))) {
      return choice;
    }
    String named = Settings.setting("AGENT_MODEL", "");
    Map<String, Object> standing = new LinkedHashMap<>();
    if (known.contains(named)) {
      standing.put("model", named);
      standing.put("why", "AGENT_MODEL in .env names it.");
    } else {
      standing.put("model", known.isEmpty() ? "" : known.get(0));
      standing.put("why", "It is the first in the list.");
    }
    standing.put("at", null);
    return standing;
  }

  /**
   * Make a model the default for new conversations.
   *
   * @param modelId The model's id.
   * @param why The reason, for people to read.
   * @param at When it was chosen, in seconds since 1970.
   * @return The choice, as {@code defaultChoice} returns it from now on.
   */
  public static Map<String, Object> choose(String modelId, String why, double at) {
    Map<String, Object> choice = new LinkedHashMap<>();
    choice.put("model", find(modelId).id);
    choice.put("why", why);
    choice.put("at", at);
    Path path = choiceFile();
    Path draft = path.resolveSibling("default-model.new");
    try {
      Files.createDirectories(path.getParent());
      Files.write(draft, Text.dumps(choice, false).getBytes(StandardCharsets.UTF_8));
      // In one move, so a reader never sees half of it.
      Files.move(draft, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (IOException failed) {
      throw new UncheckedIOException(failed);
    }
    return choice;
  }

  /**
   * Choose the model that answers the application's own small questions: the first in the list.
   *
   * @return The model.
   * @throws Problem No model is switched on (a {@code ConnectionError} in Python).
   */
  public static Model helper() {
    List<Model> listedNow = offered();
    if (listedNow.isEmpty()) {
      throw new Problem("ConnectionError", "no model is switched on");
    }
    return listedNow.get(0);
  }

  /**
   * Ask a model one question. It can only answer in the given shape.
   *
   * @param model The model.
   * @param prompt What it should do.
   * @param data What it should read.
   * @param shape The JSON schema of the answer.
   * @param waiting What to do twice a second while the answer is awaited. What it throws ends the wait.
   * @return The answer.
   * @throws Problem The model is switched off (a {@code ConnectionError} in Python), or the answer is not in the shape
   * (a
   *     {@code ValueError}).
   */
  public static Map<String, Object> ask(
      Model model, String prompt, String data, Map<String, Object> shape, Runnable waiting) {
    if (Files.exists(Shared.MODEL_DOWN)) {
      throw new Problem("ConnectionError", "the model is switched off");
    }
    Map<String, Object> body = new LinkedHashMap<>();
    body.put("temperature", 0);
    body.put("max_tokens", 400);
    body.put("messages", Arrays.asList(message("system", prompt), message("user", data)));
    body.put("chat_template_kwargs", Collections.singletonMap("enable_thinking", false));
    Map<String, Object> schema = new LinkedHashMap<>();
    schema.put("name", "answer");
    schema.put("schema", shape);
    Map<String, Object> format = new LinkedHashMap<>();
    format.put("type", "json_schema");
    format.put("json_schema", schema);
    body.put("response_format", format);
    String url = model.url + "/chat/completions";
    Http.Response reply = Http.post(url, model.headers(), json(model.prepared(body)), ASK_SECONDS, waiting).orRaise();
    Map<String, Object> said = Text.map(Text.parse(reply.text()));
    if (!said.containsKey("choices")) {
      throw new Problem("KeyError", "'choices'");
    }
    Object content = Text.map(Text.map(Text.list(said.get("choices")).get(0)).get("message")).get("content");
    if (!(content instanceof String)) {
      throw new Problem("TypeError", "the JSON object must be str, bytes or bytearray, not " + typeName(content));
    }
    Object answer = Text.parse((String) content);
    if (!(answer instanceof Map) || !Text.map(answer).keySet().equals(Text.map(shape.get("properties")).keySet())) {
      throw new Problem("ValueError", "the model's answer is not in the shape it was asked for");
    }
    return Text.map(answer);
  }

  /**
   * Send a chat-completions request that asks for a stream, and read the answer as it is written.
   *
   * @param model The model, whose server gets the request.
   * @param body The request, as {@code Model.prepared} made it.
   * @param began When the clock started, by {@code System.nanoTime}.
   * @param waiting What to do twice a second while the answer is awaited. What it throws ends the wait.
   * @return The whole answer, and in {@code first} how many seconds its first word took.
   * @throws Http.StatusError The server refused; its answer has been read, so its text can be shown.
   * @throws Http.TransportError The server could not be reached, or stopped in the middle.
   */
  public static Streamed stream(Model model, Map<String, Object> body, long began, Runnable waiting) {
    Streamed streamed = new Streamed();
    RuntimeException[] unreadable = new RuntimeException[1];
    try {
      Http.stream(
              model.url + "/chat/completions",
              model.headers(),
              json(body),
              CONNECT_SECONDS,
              line -> {
                try {
                  if (streamed.answer.take(line) && streamed.first == 0) {
                    streamed.first = (System.nanoTime() - began) / 1e9;
                  }
                } catch (RuntimeException wrong) {
                  unreadable[0] = wrong;
                  throw wrong;
                }
              },
              waiting)
          .orRaise();
    } catch (Http.TransportError error) {
      throw unreadable[0] != null ? unreadable[0] : error;
    }
    return streamed;
  }

  /** A model's whole answer, and how long its first word took. */
  public static final class Streamed {
    /** The answer. */
    public final Stream.Answer answer = new Stream.Answer();

    /** Seconds until the first word, or 0 when it said nothing. */
    public double first;

    Streamed() {}
  }

  /**
   * Name the setting that holds a field of a provider.
   *
   * @param providerId The provider's id, such as {@code groq}.
   * @param path The field, such as {@code API_KEY}, or {@code apiKey} and {@code baseUrl} as the form names them.
   * @return The setting's name, such as {@code GROQ_API_KEY}.
   */
  public static String fieldSetting(String providerId, String path) {
    String field = path.equals("baseUrl") ? "url" : path.replaceAll("([a-z])([A-Z])", "$1_$2");
    return (providerId + "_" + field).replaceAll("[^A-Za-z0-9]", "_").toUpperCase(Locale.ROOT);
  }

  /**
   * Write a request's body as JSON, without spaces and with every character as it is.
   *
   * @param body The request.
   * @return The JSON.
   */
  public static String json(Map<String, Object> body) {
    try {
      return Shared.JSON.writeValueAsString(body);
    } catch (JsonProcessingException failed) {
      throw new IllegalArgumentException(failed);
    }
  }

  /**
   * Read a setting that holds several values, with commas between them.
   *
   * @param name Its name.
   * @return The values, without the spaces around them.
   */
  public static List<String> listed(String name) {
    List<String> entries = new ArrayList<>();
    for (String entry : Settings.setting(name, "").split(",")) {
      if (!Text.strip(entry).isEmpty()) {
        entries.add(Text.strip(entry));
      }
    }
    return entries;
  }

  /** Find the file with the choice. */
  private static Path choiceFile() {
    return Shared.STATE_DIR.resolve("default-model.json");
  }

  private static Map<String, Object> message(String role, String content) {
    Map<String, Object> message = new LinkedHashMap<>();
    message.put("role", role);
    message.put("content", content);
    return message;
  }

  /** Copy a value read from JSON with everything in it, so that a change to the copy leaves the first one alone. */
  private static Object copy(Object value) {
    if (value instanceof Map) {
      Map<String, Object> copied = new LinkedHashMap<>();
      for (Map.Entry<String, Object> entry : Text.map(value).entrySet()) {
        copied.put(entry.getKey(), copy(entry.getValue()));
      }
      return copied;
    }
    if (value instanceof List) {
      List<Object> copied = new ArrayList<>();
      for (Object each : (List<?>) value) {
        copied.add(copy(each));
      }
      return copied;
    }
    return value;
  }

  private static String text(Map<String, Object> entry, String name) {
    Object value = entry.get(name);
    return value == null ? "" : String.valueOf(value);
  }

  private static List<String> texts(Object value) {
    List<String> found = new ArrayList<>();
    for (Object each : Text.list(value)) {
      found.add(String.valueOf(each));
    }
    return found;
  }

  /** Name a JSON value's kind as Python does in an error message. */
  private static String typeName(Object value) {
    if (value == null) {
      return "NoneType";
    }
    return value instanceof Map ? "dict" : value instanceof List ? "list" : value instanceof Boolean ? "bool" : "int";
  }
}
