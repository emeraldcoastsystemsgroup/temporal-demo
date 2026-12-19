/**
 * Calls to the demo's JSON API, and a shared poller so several components can read one endpoint
 * without each asking the server separately.
 *
 * Every address begins with the language a visitor chose: `/java/business` is the business page with Java's workers.
 * Each call to the server keeps it, `/java/api/overview`, so the workers of that language carry out what a request
 * starts. A component that needs `fetch` itself uses `request`, and a link to another page uses `page`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */

const FIRST_LANGUAGE = "python";

/**
 * Say which language this page runs in: the first part of its address.
 *
 * @returns {string} The language's key, such as `python` or `java`.
 */
export function language() {
  return location.pathname.split("/")[1] || FIRST_LANGUAGE;
}

/**
 * Write the address of a page or a call in this page's language.
 *
 * @param {string} path The address without a language, such as `/watch?id=1` or `/api/overview`.
 * @returns {string} The same, after the language: `/java/watch?id=1`.
 */
export function page(path) {
  return `/${language()}${path}`;
}

/**
 * Open this page in another language: the same address, after that language's key.
 *
 * @param {string} key The language's key.
 */
export function chooseLanguage(key) {
  const rest = location.pathname.slice(language().length + 1) || "/";
  location.assign(`/${key}${rest}${location.search}${location.hash}`);
}

/**
 * Ask the server for something, as `fetch` does, in this page's language.
 *
 * @param {string} path The address on this server, such as `/api/overview`.
 * @param {RequestInit} options What `fetch` takes.
 * @returns {Promise<Response>} The answer.
 */
export function request(path, options = {}) {
  return fetch(path.startsWith("/") ? page(path) : path, options);
}

let languageList = null;

/**
 * List the languages the demo's workers are written in. All callers share one request.
 *
 * @returns {Promise<Object[]>} Each language: its key and title, whether it can run here and what is missing, the
 *     kinds of worker it has, and the parts it leaves to the first language.
 */
export function languages() {
  languageList ??= api("/api/languages").catch((error) => {
    languageList = null;
    throw error;
  });
  return languageList;
}

/**
 * Call the API and return its JSON.
 *
 * @param {string} path The address, such as `/api/overview`.
 * @param {{method?: string, body?: Object}} options The HTTP method, and the data to send as JSON.
 * @returns {Promise<Object>} The answer.
 * @throws {Error} The server refused. The message is its reason.
 */
export async function api(path, { method = "GET", body } = {}) {
  const response = await request(path, {
    method,
    headers: body === undefined ? {} : { "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(data.detail || response.statusText);
  return data;
}

/**
 * Run a task now and then again and again, never two at once.
 *
 * A task that fails is skipped quietly; the next turn tries again.
 *
 * @param {number} milliseconds The time between two turns.
 * @param {function(): (Promise|void)} task The work to do.
 * @returns {function(): void} Stops the repetition.
 */
export function every(milliseconds, task) {
  let busy = false;
  let stopped = false;
  const tick = async () => {
    if (busy || stopped) return;
    busy = true;
    try {
      await task();
    } catch {
      /* the next tick tries again */
    } finally {
      busy = false;
    }
  };
  tick();
  const timer = setInterval(tick, milliseconds);
  return () => {
    stopped = true;
    clearInterval(timer);
  };
}

// One poller of /api/overview, shared by every component that subscribes to it.
const listeners = new Set();
let stopOverview = null;

/**
 * Subscribe to `/api/overview`. All subscribers share one poller.
 *
 * @param {function(Object): void} listener Receives each new overview.
 * @returns {function(): void} Ends the subscription.
 */
export function onOverview(listener) {
  listeners.add(listener);
  if (!stopOverview) {
    stopOverview = every(1500, async () => {
      const data = await api("/api/overview");
      listeners.forEach((notify) => notify(data));
    });
  }
  return () => listeners.delete(listener);
}
