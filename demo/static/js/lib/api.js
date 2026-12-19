/**
 * Calls to the demo's JSON API, and a shared poller so several components can read one endpoint
 * without each asking the server separately.
 *
 * Every request names the language a visitor chose, in the header `X-Language`: the workers of that language carry
 * out what the request starts. A component that needs `fetch` itself uses `request`, which adds the header.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */

const LANGUAGE_HEADER = "X-Language";
const LANGUAGE_KEPT = "language";
const FIRST_LANGUAGE = "python";

/**
 * Say which language the visitor chose. The choice is kept in this browser.
 *
 * @returns {string} The language's key, such as `python` or `java`.
 */
export function language() {
  try {
    return localStorage.getItem(LANGUAGE_KEPT) || FIRST_LANGUAGE;
  } catch {
    return FIRST_LANGUAGE; // a browser that keeps nothing
  }
}

/**
 * Keep the visitor's choice of language for every page.
 *
 * @param {string} key The language's key.
 */
export function chooseLanguage(key) {
  try {
    localStorage.setItem(LANGUAGE_KEPT, key);
  } catch {
    /* a browser that keeps nothing stays with the first language */
  }
}

/**
 * Ask the server for something, as `fetch` does, and name the chosen language.
 *
 * @param {string} path The address.
 * @param {RequestInit} options What `fetch` takes.
 * @returns {Promise<Response>} The answer.
 */
export function request(path, options = {}) {
  return fetch(path, { ...options, headers: { ...options.headers, [LANGUAGE_HEADER]: language() } });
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
