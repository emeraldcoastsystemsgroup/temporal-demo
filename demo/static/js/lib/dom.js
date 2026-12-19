/** Small DOM and formatting helpers. Everything from the server is inserted as text, never as HTML.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */

/**
 * Create an element.
 *
 * @param {string} tag The element's name, such as `div`.
 * @param {string} className Its classes, separated by spaces.
 * @param {*} text Its text. It is never read as HTML.
 * @returns {HTMLElement} The new element.
 */
export function el(tag, className = "", text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

/**
 * Show text written by a model, with the two Markdown marks it uses most: `**bold**` and `code`.
 *
 * @param {string} text The text.
 * @returns {HTMLElement} The text in a box.
 */
export function prose(text) {
  const box = el("div", "answer");
  for (const part of text.split(/(\*\*[^*\n]+\*\*|`[^`\n]+`)/)) {
    if (/^\*\*.+\*\*$/.test(part)) box.append(el("strong", "", part.slice(2, -2)));
    else if (/^`.+`$/.test(part)) box.append(el("code", "", part.slice(1, -1)));
    else box.append(part);
  }
  return box;
}

/**
 * Show a text in which an address can be opened.
 *
 * @param {string} text The text.
 * @returns {HTMLElement} The text, with a link for every http address in it.
 */
export function linked(text) {
  const box = el("span");
  for (const part of text.split(/(https?:\/\/[^\s,]+)/)) {
    if (/^https?:/.test(part)) {
      const link = el("a", "", part);
      box.append(Object.assign(link, { href: part, target: "_blank", rel: "noopener" }));
    } else box.append(part);
  }
  return box;
}

/**
 * Make a button. It is disabled while its work runs, and reports an error.
 *
 * @param {string} label The button's text.
 * @param {string} className Its classes, separated by spaces.
 * @param {function(): (Promise|void)} onClick The work to do.
 * @returns {HTMLButtonElement} The button.
 */
export function button(label, className, onClick) {
  const node = el("button", className, label);
  node.addEventListener("click", async () => {
    node.disabled = true;
    try {
      await onClick();
    } catch (error) {
      alert(error.message);
    } finally {
      node.disabled = false;
    }
  });
  return node;
}

/**
 * Make a list to choose one thing from.
 *
 * @param {Object<string, (string|{name: string, group?: string, disabled?: boolean, hint?: string})>} options What
 *   each value is called. With a `group`, it stands under that heading; `disabled` shows it without letting anyone
 *   choose it, and `hint` says more under the pointer, such as why not.
 * @param {string} chosen The value that is chosen now.
 * @param {string} label What the list is for, for a screen reader and the pointer.
 * @param {function(string): void} onChoose Receives the new value.
 * @returns {HTMLSelectElement} The list.
 */
export function choice(options, chosen, label, onChoose) {
  const list = el("select");
  const groups = {};
  for (const [value, said] of Object.entries(options)) {
    const { name, group, disabled = false, hint = "" } = typeof said === "string" ? { name: said } : said;
    const option = el("option", "", name);
    Object.assign(option, { value, disabled, selected: value === chosen, title: hint });
    if (!group) {
      list.append(option);
      continue;
    }
    if (!groups[group]) {
      groups[group] = el("optgroup");
      groups[group].label = group;
      list.append(groups[group]);
    }
    groups[group].append(option);
  }
  list.title = label;
  list.setAttribute("aria-label", label);
  list.addEventListener("change", () => onChoose(list.value));
  return list;
}

/** Format a time as hours, minutes and seconds. */
export const clock = (date) => date.toLocaleTimeString([], { hour12: false });

/** Format an ISO time as hours, minutes and seconds. */
export const isoClock = (isoTime) => (isoTime ? clock(new Date(isoTime)) : "");

/**
 * Say when something happened: the time, with the date in front of it unless that is today.
 *
 * @param {string} isoTime The time in ISO form.
 * @returns {string} Such as "6:41 PM" or "Dec 15, 6:41 PM".
 */
export function day(isoTime) {
  const moment = new Date(isoTime);
  const time = { hour: "numeric", minute: "2-digit" };
  const isToday = moment.toDateString() === new Date().toDateString();
  return moment.toLocaleString("en-US", isToday ? time : { month: "short", day: "numeric", ...time });
}

/** Format a number of seconds, also a very small one. */
export const short = (seconds) => (seconds > 0 && seconds < 0.1 ? "< 0.1 s" : `${seconds.toFixed(1)} s`);

/** Format an amount in dollars. */
export const money = (amount) => Number(amount).toLocaleString("en-US", { style: "currency", currency: "USD" });

/**
 * Describe how long ago a time was: "12s ago", "3m ago" or "2h ago".
 *
 * @param {string} isoTime The time in ISO form.
 * @returns {string} The description.
 */
export function ago(isoTime) {
  const seconds = Math.max(0, Math.round((Date.now() - new Date(isoTime).getTime()) / 1000));
  if (seconds < 60) return `${seconds}s ago`;
  return seconds < 3600 ? `${Math.round(seconds / 60)}m ago` : `${Math.round(seconds / 3600)}h ago`;
}

/**
 * Describe the time between two moments, as "1.5 s" or "2 min".
 *
 * @param {string} startIso The beginning, in ISO form.
 * @param {string} endIso The end, in ISO form.
 * @returns {string} The description, or an empty string when one of them is missing.
 */
export function duration(startIso, endIso) {
  if (!startIso || !endIso) return "";
  const seconds = (new Date(endIso) - new Date(startIso)) / 1000;
  return seconds < 60 ? `${seconds.toFixed(1)} s` : `${Math.round(seconds / 60)} min`;
}

/**
 * Write a JSON value in one line, cut when it is long.
 *
 * @param {*} value The value.
 * @param {number} max The most characters to keep.
 * @returns {string} The text.
 */
export function brief(value, max = 160) {
  if (value === null || value === undefined || value === "") return "";
  const text = typeof value === "string" ? value : JSON.stringify(value);
  return text.length > max ? `${text.slice(0, max - 1)}…` : text;
}

/**
 * Replace everything inside an element.
 *
 * @param {HTMLElement} host The element to fill.
 * @param {...(Node|string|null)} children The new contents. Empty ones are left out.
 */
export function render(host, ...children) {
  host.replaceChildren(...children.filter(Boolean));
}
