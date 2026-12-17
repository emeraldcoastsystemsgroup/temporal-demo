/**
 * Translates between the two forms a model call has here: the chat-completions API, which every harness and every
 * comparison of this project speaks, and the messages and events of Cline's library, which knows how to call the rest.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */

/** How the library says that an answer ended, and what chat-completions calls it. */
const ENDINGS = { "tool-calls": "tool_calls", "max-tokens": "length", "content-filter": "content_filter" };

/** How many tool calls the signatures are kept of. */
const MOST_SIGNATURES = 5000;

/**
 * What a provider attached to a tool call, by the call's id. Some, such as Gemini, want it back with the next request.
 * Chat-completions has no place for it, and a harness would drop it.
 */
const signatures = new Map();

/**
 * Read a message's text, whether it is one text or a list of parts.
 *
 * @param {string|Object[]|null|undefined} content The message's content.
 * @returns {string} The text.
 */
function textOf(content) {
  if (typeof content === "string") return content;
  return (content ?? []).map((part) => part.text ?? "").join("");
}

/**
 * Translate what a person sent: text, and pictures if there are any.
 *
 * @param {string|Object[]} content The message's content.
 * @returns {Object[]} The library's parts.
 */
function partsOf(content) {
  if (typeof content === "string") return [{ type: "text", text: content }];
  return content.map((part) =>
    part.type === "image_url" ? { type: "image", image: part.image_url.url } : { type: "text", text: part.text ?? "" },
  );
}

/**
 * Read a tool call's arguments. A model can write something that is not JSON; the next turn still has to show it.
 *
 * @param {string} written The arguments as text.
 * @returns {Object} The arguments.
 */
function argumentsOf(written) {
  try {
    return JSON.parse(written || "{}");
  } catch {
    return { text: written };
  }
}

/**
 * Translate a chat-completions request.
 *
 * @param {string} providerId The provider that gets it.
 * @param {Object} body The request.
 * @returns {Object} What the library's `stream` takes.
 */
export function toLibrary(providerId, body) {
  const instructions = [];
  const messages = [];
  const tools = new Map();
  for (const message of body.messages) {
    const content = [];
    let role = message.role;
    if (role === "system" || role === "developer") {
      instructions.push(textOf(message.content));
      continue;
    }
    if (role === "tool") {
      const toolCallId = message.tool_call_id;
      content.push({
        type: "tool-result",
        toolCallId,
        toolName: tools.get(toolCallId) ?? "tool",
        output: textOf(message.content),
      });
    } else if (role === "assistant") {
      const text = textOf(message.content);
      if (text) content.push({ type: "text", text });
      for (const call of message.tool_calls ?? []) {
        tools.set(call.id, call.function.name);
        content.push({
          type: "tool-call",
          toolCallId: call.id,
          toolName: call.function.name,
          input: argumentsOf(call.function.arguments),
          metadata: signatures.get(call.id),
        });
      }
    } else {
      role = "user";
      content.push(...partsOf(message.content));
    }
    if (content.length) messages.push({ id: `message-${messages.length}`, role, content, createdAt: Date.now() });
  }
  const shape = body.response_format?.json_schema?.schema;
  if (shape) instructions.push(`Answer with one JSON object and nothing else. Its schema: ${JSON.stringify(shape)}`);
  return {
    providerId,
    modelId: body.model,
    systemPrompt: instructions.join("\n\n") || undefined,
    messages,
    tools: body.tools?.map(({ function: tool }) => ({
      name: tool.name,
      description: tool.description ?? "",
      inputSchema: tool.parameters ?? { type: "object", properties: {} },
    })),
    temperature: body.temperature,
    maxTokens: body.max_completion_tokens ?? body.max_tokens,
    reasoning: body.reasoning_effort ? { effort: body.reasoning_effort } : { preferOff: true },
  };
}

/** Collects the library's events, and gives each one as a piece of a chat-completions answer. */
export class Answer {
  /**
   * Start an empty answer.
   *
   * @param {string} model The model's name.
   */
  constructor(model) {
    this.frame = { id: `chatcmpl-${crypto.randomUUID()}`, created: Math.floor(Date.now() / 1000), model };
    this.text = "";
    this.thought = "";
    this.calls = [];
    this.usage = undefined;
    this.ending = "stop";
  }

  /**
   * Take one event.
   *
   * @param {Object} event The library's event.
   * @returns {?Object} The piece to send on, or null when nobody needs to hear of it.
   */
  take(event) {
    if (event.type === "text-delta") {
      this.text += event.text;
      return this.#piece({ content: event.text });
    }
    if (event.type === "reasoning-delta") {
      this.thought += event.text;
      return this.#piece({ reasoning_content: event.text });
    }
    if (event.type === "tool-call-delta") return this.#toolCall(event);
    if (event.type === "usage") this.usage = usageOf(event.usage);
    if (event.type === "finish") this.ending = ENDINGS[event.reason] ?? "stop";
    return null;
  }

  /**
   * Take a tool call, or a part of one.
   *
   * @param {Object} event The library's event.
   * @returns {Object} The piece to send on.
   */
  #toolCall(event) {
    let index = this.calls.findIndex((call) => call.id === event.toolCallId);
    const written = event.inputText ?? (event.input === undefined ? "" : JSON.stringify(event.input));
    if (index < 0) {
      index = this.calls.length;
      this.calls.push({ id: event.toolCallId, type: "function", function: { name: event.toolName, arguments: "" } });
    }
    const call = this.calls[index];
    const isNew = !call.function.arguments;
    call.function.arguments += written;
    if (event.metadata) remember(call.id, event.metadata);
    const named = isNew ? { id: call.id, type: "function" } : {};
    return this.#piece({
      tool_calls: [{ index, ...named, function: { ...(isNew && { name: call.function.name }), arguments: written } }],
    });
  }

  /**
   * Wrap what was added in the form of a streamed answer.
   *
   * @param {Object} delta What was added.
   * @returns {Object} The piece.
   */
  #piece(delta) {
    return { ...this.frame, object: "chat.completion.chunk", choices: [{ index: 0, delta, finish_reason: null }] };
  }

  /**
   * Give the last pieces: how the answer ended, and what it took.
   *
   * @returns {Object[]} The pieces.
   */
  last() {
    const ended = this.#piece({});
    ended.choices[0].finish_reason = this.ending;
    const counted = { ...this.frame, object: "chat.completion.chunk", choices: [], usage: this.usage };
    return this.usage ? [ended, counted] : [ended];
  }

  /**
   * Give the whole answer at once, for a caller that did not ask for pieces.
   *
   * @param {boolean} asJson Whether the caller asked for JSON, which some models put between code fences.
   * @returns {Object} The answer.
   */
  whole(asJson) {
    const content = asJson ? this.text.replace(/^\s*```(?:json)?\s*|\s*```\s*$/g, "") : this.text;
    const message = { role: "assistant", content, ...(this.calls.length && { tool_calls: this.calls }) };
    return {
      ...this.frame,
      object: "chat.completion",
      choices: [{ index: 0, message, finish_reason: this.ending }],
      usage: this.usage,
    };
  }
}

/**
 * Keep what a provider attached to a tool call.
 *
 * @param {string} id The call's id.
 * @param {Object} metadata What it attached.
 */
function remember(id, metadata) {
  signatures.set(id, metadata);
  if (signatures.size > MOST_SIGNATURES) signatures.delete(signatures.keys().next().value);
}

/**
 * Translate what a call took.
 *
 * @param {Object} usage The library's counts.
 * @returns {Object} The counts as chat-completions names them, and the price in dollars when the model's is known.
 */
function usageOf(usage) {
  const [prompt, completion] = [usage.inputTokens ?? 0, usage.outputTokens ?? 0];
  return {
    prompt_tokens: prompt,
    completion_tokens: completion,
    total_tokens: prompt + completion,
    prompt_tokens_details: { cached_tokens: usage.cacheReadTokens ?? 0 },
    cost: usage.totalCost,
  };
}
