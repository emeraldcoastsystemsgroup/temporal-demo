/**
 * <stored-view>: what Temporal stored for one post, read back from the workflow's history. One record for each
 * activity: the context the model was sent, as one text, and what it answered.
 *
 * `show({ view, chat, number })` chooses the post; set `busy` while it is being answered.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "./json-view.js";
import { api, every, request } from "../lib/api.js";
import { brief, button, el, prose, render } from "../lib/dom.js";

/** What each outcome means. */
const STATUS = { more: "wants another turn", done: "answered", asks: "needs a person" };

/** The records of one post: a list, and the chosen one in full. */
class StoredView extends HTMLElement {
  /** Say what will be shown here. */
  connectedCallback() {
    this.context = document.createElement("json-view"); // one for all records, so what is unfolded stays so
    this.#clear();
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /**
   * Show another post.
   *
   * @param {?Object} post The view, the conversation and the post's number.
   */
  show(post) {
    this.stop?.();
    this.last = "";
    this.chosen = null; // the newest record, until one is chosen
    if (!post) {
      this.#clear();
      return;
    }
    this.path = `/api/chat/${post.view}/${post.chat}/posts/${post.number}`;
    let tick = 0;
    this.stop = every(1000, () => (this.busy || tick++ % 5 === 0 ? this.#refresh() : null));
  }

  /** Say that there is no record yet. */
  #clear() {
    render(this, el("p", "muted small", "Each finished activity adds a record here."));
  }

  /** Ask for the records, and redraw if they changed. */
  async #refresh() {
    const path = this.path;
    const { steps } = await api(path);
    const text = JSON.stringify(steps);
    if (path !== this.path || text === this.last) return;
    this.last = text;
    this.steps = steps;
    await this.#draw();
  }

  /** Draw the list and the chosen record. */
  async #draw() {
    const finished = this.steps.filter((step) => step.status);
    if (!finished.length) {
      this.#clear();
      return;
    }
    const index = this.chosen ?? this.steps.lastIndexOf(finished.at(-1));
    const list = el("ul", "records");
    this.steps.forEach((step, place) => list.append(this.#record(step, place, place === index)));
    const detail = el("div");
    render(this, list, detail);
    const step = this.steps[index];
    if (!step?.status) return;
    const path = this.path;
    const response = await request(`${path}/${index}/context`);
    const context = response.ok ? await response.text() : "";
    if (path !== this.path) return;
    this.context.show(context || "The harness was restarted before it could say.", ["messages"]);
    render(
      detail,
      el("div", "label", step.model_calls > 1 ? "The context of its last turn" : "The context"),
      this.context,
      ...this.#answered(step),
    );
  }

  /**
   * Draw one entry of the list.
   *
   * @param {Object} step The activity.
   * @param {number} index Its place in the post, from 0.
   * @param {boolean} selected Whether it is the chosen one.
   * @returns {HTMLElement} The list item.
   */
  #record(step, index, selected) {
    const item = el("li", selected ? "selected" : "");
    const facts = step.status
      ? [
          STATUS[step.status],
          `context ${step.context_size.toLocaleString()} characters`,
          step.model_calls === 1 ? "1 model call" : `${step.model_calls} model calls`,
        ]
      : ["not finished"];
    if (step.attempts > 1) facts.push(`attempt ${step.attempts}`);
    item.append(
      button(step.label, "link what", () => {
        this.chosen = index;
        return this.#draw();
      }),
      el("div", "small muted", facts.join(" · ")),
    );
    return item;
  }

  /**
   * Draw what the activity returned.
   *
   * @param {Object} step The activity.
   * @returns {HTMLElement[]} The answer, the tools and the tokens.
   */
  #answered(step) {
    const parts = [el("div", "label", "What it answered")];
    if (step.response) parts.push(prose(step.response));
    for (const tool of step.tools) parts.push(el("div", "small", `${tool.name}: ${brief(tool.input, 120)}`));
    if (step.tokens_in)
      parts.push(
        el(
          "div",
          "small muted",
          `${step.tokens_in.toLocaleString()} tokens in, ${step.tokens_out.toLocaleString()} out`,
        ),
      );
    return parts;
  }
}

customElements.define("stored-view", StoredView);
