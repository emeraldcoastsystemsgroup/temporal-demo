/**
 * Calls models through Cline's own library, and offers them over the chat-completions API.
 *
 *     GET  /<provider>/models             the provider's models, asked at the provider when it can list them
 *     POST /<provider>/chat/completions   one model call, streamed or whole
 *
 * `python -m agent.library` starts it. It reads the providers' settings from .env for every call, so a change counts at
 * once. It listens on this computer only and wants the token that its starter made, because whoever may call it uses
 * the keys in .env.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { readFileSync } from "node:fs";
import { createServer } from "node:http";
import { pathToFileURL } from "node:url";
import { parseEnv } from "node:util";

import { Answer, toLibrary } from "./messages.mjs";

const { LIBRARY, LIBRARY_PORT, LIBRARY_TOKEN, SETTINGS_FILE } = process.env;
const library = await import(pathToFileURL(`${LIBRARY}/dist/index.js`));
const manifests = new Map(
  library
    .createGateway({})
    .listProviders()
    .map((provider) => [provider.id, provider]),
);

/** Headers of a streamed answer. */
const STREAM = { "Content-Type": "text/event-stream", "Cache-Control": "no-store" };

/** What a failed call answers when no provider gave a status, by the word the library has for the reason. */
const STATUS = { auth: 401, context_window_exceeded: 413 };

/** How long a provider may take to list its models, in milliseconds. */
const LISTING = 8000;

/** An answer that is an error, with its HTTP status. */
class Refusal extends Error {
  /**
   * Make one.
   *
   * @param {number} status The HTTP status.
   * @param {string} message What went wrong.
   * @param {string|null} [wait] When trying again makes sense, as the provider's Retry-After said it.
   */
  constructor(status, message, wait) {
    super(message);
    this.status = status;
    this.headers = wait ? { "Retry-After": wait } : {};
  }
}

/** One call's way to its provider. It stops at the first refusal and remembers it. */
class Line {
  /** Why the provider refused, if it did. */
  refusal = null;

  /**
   * Send one request of the library. The library would try a busy provider again by itself, unseen, and forget the
   * status. Here the Workflow does that, with its own waits, where everybody can see it.
   *
   * @param {string|URL|Request} address Where to.
   * @param {Object} [options] As for `fetch`.
   * @returns {Promise<Response>} The provider's answer.
   */
  fetch = async (address, options) => {
    let answer;
    try {
      answer = await fetch(address, options);
    } catch (error) {
      if (options?.signal?.aborted) throw error;
      this.refusal = new Refusal(503, `the provider cannot be reached: ${error.cause?.message ?? error.message}`);
      throw this.refusal;
    }
    if (answer.ok) return answer;
    this.refusal = new Refusal(answer.status, reasonIn(await answer.text()), answer.headers.get("retry-after"));
    throw this.refusal;
  };
}

/**
 * Find the sentence in a provider's error.
 *
 * @param {string} text The body of its answer.
 * @returns {string} What it says, as far as it can be told.
 */
function reasonIn(text) {
  try {
    const body = JSON.parse(text);
    const { error } = Array.isArray(body) ? body[0] : body;
    return error?.message ?? body.message ?? body.detail ?? (typeof error === "string" ? error : text);
  } catch {
    return text || "the provider gave no reason";
  }
}

/**
 * Name the setting that holds one field of a provider: `bedrock` and `aws.accessKey` make `BEDROCK_AWS_ACCESS_KEY`.
 * `python/agent/library.py` has the same rule.
 *
 * @param {string} provider The provider's id.
 * @param {string} path The field's path.
 * @returns {string} The setting's name.
 */
function settingName(provider, path) {
  const field = path === "baseUrl" ? "url" : path.replace(/([a-z])([A-Z])/g, "$1_$2");
  return `${provider}_${field}`.replace(/[^A-Za-z0-9]/g, "_").toUpperCase();
}

/**
 * Read a provider's settings from .env. A variable of the environment wins, as everywhere in this project.
 *
 * @param {Object} manifest The library's description of the provider.
 * @returns {Object<string, string|boolean>} The values that are set, by the field's path.
 */
function settingsOf(manifest) {
  let file = {};
  try {
    file = parseEnv(readFileSync(SETTINGS_FILE, "utf8"));
  } catch {
    // Without a file only the environment counts.
  }
  const values = {};
  for (const { path, type, defaultValue } of manifest.metadata?.configFields ?? []) {
    const name = settingName(manifest.id, path);
    const value = process.env[name] || file[name] || defaultValue;
    if (value !== undefined && value !== "") values[path] = type === "boolean" ? String(value) === "true" : value;
  }
  return values;
}

/**
 * Make the library's gateway for one provider, set up with its settings.
 *
 * @param {Object} manifest The library's description of the provider.
 * @param {string} modelId The model that will be called. One the library does not know is made known to it.
 * @param {Line} line The way to the provider.
 * @returns {Object} The gateway.
 */
function gatewayFor(manifest, modelId, line) {
  const { apiKey, baseUrl, apiLine, ...rest } = settingsOf(manifest);
  const options = {};
  for (const [path, value] of Object.entries(rest)) options[path.split(".").at(-1)] = value;
  Object.assign(options, {
    project: options.projectId,
    location: options.region,
    accessKeyId: options.accessKey,
    secretAccessKey: options.secretKey,
  });
  const isKnown = manifest.models.some((model) => model.id === modelId);
  return library.createGateway({
    builtins: [manifest.id],
    providerConfigs: [
      {
        providerId: manifest.id,
        apiKey,
        baseUrl: baseUrl ?? library.resolveProviderApiLineBaseUrl(manifest.id, apiLine),
        options,
        fetch: line.fetch,
        ...(!isKnown && { models: [...manifest.models, { id: modelId, name: modelId, capabilities: ["tools"] }] }),
      },
    ],
  });
}

/**
 * Make one model call.
 *
 * @param {Object} manifest The library's description of the provider.
 * @param {Object} body The chat-completions request.
 * @param {import("node:http").ServerResponse} response Where the answer goes.
 */
async function complete(manifest, body, response) {
  const stopped = new AbortController();
  response.on("close", () => stopped.abort());
  const line = new Line();
  const events = await gatewayFor(manifest, body.model, line).stream({
    ...toLibrary(manifest.id, body),
    signal: stopped.signal,
  });
  const answer = new Answer(body.model);
  const send = (piece) => {
    if (!response.headersSent) response.writeHead(200, STREAM);
    response.write(`data: ${JSON.stringify(piece)}\n\n`);
  };
  for await (const event of events) {
    if (event.type === "finish" && event.reason === "error") {
      const { errorClass, errorRetryable, error } = event;
      if (line.refusal) throw line.refusal;
      throw new Refusal(STATUS[errorClass] ?? (errorRetryable ? 503 : 400), error ?? "the provider gave no reason");
    }
    const piece = answer.take(event);
    if (piece && body.stream) send(piece);
  }
  if (!body.stream) return sendJson(response, 200, answer.whole(Boolean(body.response_format)));
  answer.last().forEach(send);
  return response.end("data: [DONE]\n\n");
}

/**
 * List a provider's models: what it says it has now, else what the library knows.
 *
 * @param {Object} manifest The library's description of the provider.
 * @returns {Promise<Object[]>} The models, in the form of the chat-completions API.
 */
async function modelsOf(manifest) {
  const { apiKey, baseUrl } = settingsOf(manifest);
  const address = baseUrl ?? manifest.api;
  const known = new Map(manifest.models.map((model) => [model.id, model]));
  let listed = [];
  if (address && (apiKey || baseUrl)) {
    try {
      const answer = await fetch(`${address.replace(/\/+$/, "")}/models`, {
        headers: apiKey ? { Authorization: `Bearer ${apiKey}` } : {},
        signal: AbortSignal.timeout(LISTING),
      });
      if (answer.ok) listed = ((await answer.json()).data ?? []).map((model) => model.id);
    } catch {
      // Not every provider has such a list, and one may be down. What the library knows is still useful.
    }
  }
  return (listed.length ? listed : [...known.keys()]).map((id) => ({
    id,
    object: "model",
    context_length: known.get(id)?.contextWindow,
  }));
}

/**
 * Answer with JSON.
 *
 * @param {import("node:http").ServerResponse} response Where the answer goes.
 * @param {number} status The HTTP status.
 * @param {Object} body The answer.
 * @param {Object<string, string>} [headers] More headers.
 */
function sendJson(response, status, body, headers) {
  response.writeHead(status, { "Content-Type": "application/json", ...headers }).end(JSON.stringify(body));
}

/**
 * Answer one request.
 *
 * @param {import("node:http").IncomingMessage} request The request.
 * @param {import("node:http").ServerResponse} response Where the answer goes.
 */
async function handle(request, response) {
  if (request.headers.authorization !== `Bearer ${LIBRARY_TOKEN}`) throw new Refusal(401, "the token is missing");
  const [, provider, ...rest] = new URL(request.url, "http://localhost").pathname.split("/");
  const manifest = manifests.get(decodeURIComponent(provider));
  if (!manifest) throw new Refusal(404, `the library has no provider ${provider}`);
  const route = `${request.method} ${rest.join("/")}`;
  if (route === "GET models") return sendJson(response, 200, { object: "list", data: await modelsOf(manifest) });
  if (route !== "POST chat/completions") throw new Refusal(404, `there is no ${route}`);
  const chunks = [];
  for await (const chunk of request) chunks.push(chunk);
  return complete(manifest, JSON.parse(Buffer.concat(chunks).toString("utf8")), response);
}

createServer((request, response) => {
  handle(request, response).catch((error) => {
    if (response.destroyed) return;
    // An answer that has begun cannot take its status back. Cutting the connection makes the caller try again.
    if (response.headersSent) response.destroy();
    else {
      const body = { error: { message: error.message, type: "provider_error" } };
      sendJson(response, error.status ?? 500, body, error.headers);
    }
  });
}).listen(Number(LIBRARY_PORT), "127.0.0.1", () => console.log(`model library on 127.0.0.1:${LIBRARY_PORT}`));
