/**
 * <json-view>: a JSON text as a tree that folds and unfolds. Long text inside it has its real line breaks, and JSON
 * held in a string is unfolded too. A switch shows the text exactly as it is; `bare` leaves out the switch.
 *
 * `show(text, open)` draws a text. `open` names the parts to unfold at first, such as "messages"; other parts start
 * unfolded when they are short. What a person folds or unfolds stays so when a newer text is shown.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { brief, button, el, render } from "../lib/dom.js";

const SHORT = 600; // characters: a part up to this long starts unfolded
const LINE = 80; // characters: a string up to this long stays on its key's line

/**
 * Read a text as JSON.
 *
 * @param {string} text The text.
 * @returns {?(Object|Array)} The object or list it holds, or null when it is not one.
 */
export function parsed(text) {
  if (!/^\s*[{[]/.test(text)) return null;
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

/** The tree, and the switch to the exact text. */
class JsonView extends HTMLElement {
  #text = "";
  #open = [];
  #chosen = new Map(); // path -> unfolded or not, as a person left it
  #all = null; // true or false after "Unfold all" or "Fold all"
  #exact = false;

  /**
   * Draw a text.
   *
   * @param {string} text The text.
   * @param {string[]} open The parts to unfold at first, by their path, such as `messages`.
   */
  show(text, open = []) {
    if (text === this.#text) return;
    this.#text = text;
    this.#open = open;
    this.#draw();
  }

  /** Draw the tree, or the exact text. */
  #draw() {
    const value = parsed(this.#text);
    const exact = this.#exact || !value;
    const body = exact ? el("pre", "", this.#text) : el("div", "tree");
    if (!exact) body.append(...this.#children(value, ""));
    render(this, value && !this.hasAttribute("bare") ? this.#controls() : null, body);
  }

  /**
   * Draw the switch, and the links that fold everything.
   *
   * @returns {HTMLElement} The row of controls.
   */
  #controls() {
    const row = el("div", "row controls");
    const mode = (label, exact) => {
      const choice = button(label, `small${this.#exact === exact ? " chosen" : ""}`, () => {
        this.#exact = exact;
        this.#draw();
      });
      choice.setAttribute("aria-pressed", this.#exact === exact);
      return choice;
    };
    const fold = (label, all) =>
      button(label, "link small", () => {
        this.#all = all;
        this.#chosen.clear();
        this.#draw();
      });
    row.append(mode("Readable", false), mode("Exactly as stored", true));
    if (!this.#exact) row.append(el("span", "push"), fold("Unfold all", true), fold("Fold all", false));
    return row;
  }

  /**
   * Draw what an object or a list holds.
   *
   * @param {(Object|Array)} value The object or list.
   * @param {string} path Its path from the top.
   * @returns {HTMLElement[]} One part for each entry.
   */
  #children(value, path) {
    return Object.entries(value).map(([key, child]) => this.#part(key, child, path ? `${path}.${key}` : key));
  }

  /**
   * Draw one key and its value: on one line, or folded when it holds more.
   *
   * @param {string} key The key.
   * @param {*} value The value.
   * @param {string} path The path from the top.
   * @returns {HTMLElement} The part.
   */
  #part(key, value, path) {
    const inner = typeof value === "string" ? parsed(value) : value;
    if (inner && typeof inner === "object" && Object.keys(inner).length) {
      const size = JSON.stringify(inner).length;
      return this.#fold(key, summary(inner), path, this.#open.includes(path) || size <= SHORT, () => {
        const box = el("div", "tree");
        box.append(...this.#children(inner, path));
        return box;
      });
    }
    const text = typeof value === "string" ? value.trimEnd() : "";
    if (text.length > LINE || text.includes("\n")) {
      return this.#fold(
        key,
        { says: oneLine(text), size: `${value.length.toLocaleString()} characters` },
        path,
        true,
        () => el("div", "text", text),
      );
    }
    const line = el("div", "line");
    line.append(
      el("span", "key", key),
      el("span", `value ${value === null ? "null" : typeof value}`, JSON.stringify(text || value)),
    );
    return line;
  }

  /**
   * Draw a part that folds. Its contents are made when it is first unfolded, so a long context stays quick.
   *
   * @param {string} key The key.
   * @param {{name?: string, says?: string, size?: string}} line What its one line shows while it is folded.
   * @param {string} path The path from the top.
   * @param {boolean} unfolded Whether it starts unfolded.
   * @param {function(): HTMLElement} contents Makes the contents.
   * @returns {HTMLElement} The part.
   */
  #fold(key, line, path, unfolded, contents) {
    const { name = "", says = "", size = "" } = line;
    const details = el("details");
    const head = el("summary");
    head.append(
      el("span", "key", key),
      name ? el("span", "name", name) : "",
      el("span", "says", says),
      el("span", "size", size),
    );
    details.append(head);
    const fill = () => {
      if (details.open && details.childElementCount === 1) details.append(contents());
    };
    details.open = this.#chosen.get(path) ?? this.#all ?? unfolded;
    fill();
    details.addEventListener("toggle", fill);
    head.addEventListener("click", () => this.#chosen.set(path, !details.open));
    return details;
  }
}

/** Put a text in one line, cut when it is long. */
const oneLine = (text) => brief(text.trim().replace(/\s+/g, " "), 90);

/**
 * Describe a folded part in one line.
 *
 * @param {(Object|Array)} value What it holds.
 * @returns {{name?: string, says?: string, size?: string}} Its name, its first words, and how much there is.
 */
function summary(value) {
  if (Array.isArray(value)) return { size: `${value.length} ${value.length === 1 ? "item" : "items"}` };
  const name = value.role || value.name || value.function?.name;
  const words = value.content || value.description || value.function?.description || value.function?.arguments;
  if (typeof name !== "string") return { says: oneLine(Object.keys(value).join(", ")) };
  return { name, says: typeof words === "string" ? oneLine(words) : "" };
}

customElements.define("json-view", JsonView);
