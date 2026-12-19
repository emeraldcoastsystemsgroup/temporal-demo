/**
 * <stored-view>: what Temporal stored for one post, read back from the post's history. One record for each activity:
 * for a model call the request it sent and what the model answered, for a tool what it was given and what came back.
 * The request and long output are kept beside the history, which holds a reference to them; this shows them in full.
 *
 * `show({ chat, number })` chooses the post; set `busy` while it is being answered.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "./json-view.js";
import { api, every, request } from "../lib/api.js";
import { brief, button, el, prose, render } from "../lib/dom.js";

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
   * @param {?Object} post The conversation and the post's number.
   */
  show(post) {
    this.stop?.();
    this.last = "";
    this.chosen = null; // the newest record, until one is chosen
    if (!post) {
      this.#clear();
      return;
    }
    this.path = `/api/chat/${post.chat}/posts/${post.number}`;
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
    const finished = this.steps.filter((step) => step.done && !step.failure);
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
    if (!step?.done || step.failure) return;
    const path = this.path;
    const response = await request(`${path}/${index}/context`);
    const text = response.ok ? await response.text() : "";
    if (path !== this.path) return;
    if (step.kind === "model") {
      this.context.show(text || "This request is no longer kept.", ["messages"]);
      render(detail, el("div", "label", "The request it sent"), this.context, ...this.#answered(step));
    } else {
      render(detail, el("div", "label", `${step.name}: ${brief(step.input, 120)}`), el("pre", "", text.trimEnd()));
    }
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
    const facts = !step.done
      ? ["not finished"]
      : step.failure
        ? [`failed: ${step.failure}`]
        : step.kind === "model"
          ? [step.tools.length ? `asks for ${step.tools.length} tool${step.tools.length > 1 ? "s" : ""}` : "answered"]
          : [step.ok ? "worked" : "failed", `${step.seconds.toFixed(1)} s`];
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
    const parts = [el("div", "label", "What the model answered")];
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
