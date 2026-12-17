/**
 * <search-choice>: choose one thing from a long list by typing a part of its name. Works with the mouse, and with the
 * arrow keys, Enter and Escape.
 *
 * Set `options` to [{ id, name, note, group }], `value` to the chosen id, and `label` to what it is for. With the
 * attribute `free`, a name that is not in the list can be used too. Fires "choose" with the id.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { el, render } from "../lib/dom.js";

/** How many entries are drawn at once. Typing shortens the list. */
const MOST_DRAWN = 300;

let lists = 0; // for ids, which tie each list to its box for screen readers

/** A text box with the entries that match under it. */
class SearchChoice extends HTMLElement {
  #options = [];
  #value = "";
  #shown = [];
  #marked = -1;

  /** Build the box and the list once. */
  connectedCallback() {
    if (this.box) return;
    this.box = el("input");
    this.list = el("div", "found hidden");
    this.list.id = `search-choice-${++lists}`;
    this.list.setAttribute("role", "listbox");
    for (const [name, value] of Object.entries({
      type: "text",
      role: "combobox",
      autocomplete: "off",
      spellcheck: "false",
      "aria-expanded": "false",
      "aria-controls": this.list.id,
    }))
      this.box.setAttribute(name, value);
    this.box.addEventListener("focus", () => {
      this.box.select();
      this.#open("");
    });
    this.box.addEventListener("input", () => this.#open(this.box.value));
    this.box.addEventListener("keydown", (event) => this.#key(event));
    this.box.addEventListener("blur", () => this.#close());
    render(this, this.box, this.list);
    this.#write();
  }

  /** Say what the list is for. */
  set label(text) {
    this.box.setAttribute("aria-label", text);
    this.box.placeholder = text;
  }

  /** Take the entries. */
  set options(options) {
    this.#options = options;
    this.#write();
  }

  /** The id of the chosen entry. */
  get value() {
    return this.#value;
  }

  /**
   * Choose an entry.
   *
   * @param {string} id Its id. An empty one clears the choice.
   */
  set value(id) {
    this.#value = id ?? "";
    this.#write();
  }

  /** Show the chosen entry's name in the box. */
  #write() {
    if (this.box) this.box.value = this.#options.find(({ id }) => id === this.#value)?.name ?? this.#value;
  }

  /**
   * Show the entries that contain every word of a text.
   *
   * @param {string} text What a person typed.
   */
  #open(text) {
    const words = text.toLowerCase().split(/\s+/).filter(Boolean);
    this.#shown = this.#options.filter(({ id, name }) => {
      const both = `${name} ${id}`.toLowerCase();
      return words.every((word) => both.includes(word));
    });
    const typed = text.trim();
    if (this.hasAttribute("free") && typed && !this.#options.some(({ id }) => id === typed))
      this.#shown.push({ id: typed, name: `Use “${typed}”`, note: "a name that is not in the list" });
    this.#marked = this.#shown.findIndex(({ id }) => id === this.#value);
    if (this.#marked < 0 && words.length) this.#marked = 0;
    const rows = [];
    let group;
    this.#shown.slice(0, MOST_DRAWN).forEach((entry, place) => {
      if (entry.group !== group) rows.push(el("div", "group", (group = entry.group)));
      const row = el("div", "entry");
      row.setAttribute("role", "option");
      row.append(el("span", "", entry.name), el("span", "small muted", entry.note));
      row.addEventListener("mousedown", (event) => {
        event.preventDefault(); // the box keeps the focus until the choice is made
        this.#choose(place);
      });
      rows.push(row);
    });
    if (!rows.length) rows.push(el("div", "group", "Nothing has that name."));
    render(this.list, ...rows);
    this.list.classList.remove("hidden");
    this.box.setAttribute("aria-expanded", "true");
    this.#mark();
  }

  /** Hide the list, and show the chosen entry again. */
  #close() {
    this.list.classList.add("hidden");
    this.box.setAttribute("aria-expanded", "false");
    this.#write();
  }

  /** Mark the entry that Enter would choose, and bring it into view. */
  #mark() {
    this.list.querySelectorAll(".entry").forEach((row, place) => {
      row.classList.toggle("marked", place === this.#marked);
      row.setAttribute("aria-selected", String(place === this.#marked));
      if (place === this.#marked) row.scrollIntoView({ block: "nearest" });
    });
  }

  /**
   * Choose an entry.
   *
   * @param {number} place Its place among those that are shown.
   */
  #choose(place) {
    const entry = this.#shown[place];
    if (!entry) return;
    this.#value = entry.id;
    this.box.blur();
    this.#close();
    this.dispatchEvent(new CustomEvent("choose", { detail: entry.id }));
  }

  /**
   * Follow the keys that move through a list.
   *
   * @param {KeyboardEvent} event The key.
   */
  #key(event) {
    const step = { ArrowDown: 1, ArrowUp: -1 }[event.key];
    if (step) {
      const last = Math.min(this.#shown.length, MOST_DRAWN) - 1;
      this.#marked = Math.max(0, Math.min(last, this.#marked + step));
      this.#mark();
    } else if (event.key === "Enter") this.#choose(this.#marked);
    else if (event.key === "Escape") this.box.blur();
    else return;
    event.preventDefault();
    event.stopPropagation();
  }
}

customElements.define("search-choice", SearchChoice);
