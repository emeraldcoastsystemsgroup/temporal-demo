/**
 * <chat-panel>: a conversation with the agent, wrapped by Temporal in one of two ways, from inside or from outside.
 * Each way keeps its own conversation, so switching between them compares the two. The conversation lives in
 * Temporal, not in this page: reload the page in the middle of an answer, and it carries on.
 *
 * Fires "chat" with { view, chat, busy, harness } whenever that changes, and "post" with { view, chat, number } when a
 * post starts or is selected. "answers" says which harness and which model answer from here on: { harness, model }. The
 * two lists beside the button change them at any time: what was said so far stays, and the next post goes to the others.
 * The page gives it the process view (`process`), for the approval buttons, and the harness's newest turn (`live`), for
 * the text as it is written.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "./provider-settings.js";
import { api, every } from "../lib/api.js";
import { button, choice, el, prose, render } from "../lib/dom.js";
import { harnessOptions, modelOptions, nameOf } from "../lib/models.js";

/** The two ways to put Temporal around the agent. */
export const VIEWS = {
  inside: { label: "From inside", says: "One post is the workflow. Each agentic turn is an activity." },
  outside: {
    label: "From outside",
    says: "The conversation is the workflow. Each post, with its response, is an activity.",
  },
};

/** The conversation, the switch between the two views, and the box to write in. */
class ChatPanel extends HTMLElement {
  view = "inside";
  chats = {};

  /** Build the panel and start following the conversation. */
  async connectedCallback() {
    this.switch = el("div", "views");
    this.log = el("div", "log");
    this.status = el("p", "note small");
    this.input = el("textarea");
    this.input.rows = 2;
    this.input.placeholder = "Ask for anything: a program, an order, an explanation";
    this.input.addEventListener("keydown", (event) => {
      if (event.key === "Enter" && !event.shiftKey) {
        event.preventDefault();
        this.#submit();
      }
    });
    this.send = button("Post", "primary", () => this.#submit());
    this.halt = button("Stop", "danger", () => this.#halt());
    this.halt.title = "Cancels the answer in Temporal, and tells the harness to stop";
    const form = el("div", "form");
    const row = el("div", "row");
    this.choices = el("div", "row choices");
    row.append(
      button("Other providers…", "", () => this.providers.open()),
      this.halt,
      this.send,
    );
    form.append(this.input, this.choices, row);
    this.providers = el("provider-settings");
    this.providers.addEventListener("changed", async ({ detail: { model } }) => {
      this.settings = await api("/api/chat");
      if (model) this.picked = { ...this.picked, model };
      delete this.choices.dataset.key;
      this.#draw();
    });
    render(this, this.switch, this.log, this.status, form, this.providers);
    this.settings = await api("/api/chat");
    if (this.settings.sandbox) this.note = `The chat is off. ${this.settings.sandbox}`;
    else if (!this.settings.harness) this.note = "No harness is installed. Run: python -m agent.install";
    else if (!this.settings.models.length)
      this.note = "The chat needs a model. Name one in .env (see docs/AGENT.md), then load this page again.";
    this.#draw();
    this.stop = every(1000, () => this.refresh());
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /** The id of this view's conversation, or null when there is none yet. */
  get chat() {
    return this.chats[this.view] || null;
  }

  /**
   * Show a conversation, or an empty one, in one of the two views.
   *
   * @param {string} view `inside` or `outside`.
   * @param {?string} chat The conversation's id.
   */
  async open(view, chat) {
    this.view = view;
    this.chats[view] = chat;
    this.state = null;
    this.waiting = null;
    this.process = null;
    this.live = null;
    this.drawn = "";
    this.picked = {}; // the harness and the model a person chose for this conversation
    this.#changed();
    if (chat) await this.refresh();
    if (this.state) this.#select(this.state.posts);
    else this.dispatchEvent(new CustomEvent("post", { detail: null, bubbles: true }));
    this.#draw();
    this.input?.focus();
  }

  /** Read the conversation from Temporal again. */
  async refresh() {
    const { view, chat } = this;
    if (!chat) return;
    const state = await api(`/api/chat/${view}/${chat}`);
    if (view !== this.view || chat !== this.chat) return;
    this.state = state;
    if (this.waiting && state.posts >= this.waiting.number) this.waiting = null;
    this.#changed();
    this.#draw();
  }

  /**
   * Take the process view's newest picture: where the agent is, and whether it waits for a person.
   *
   * @param {?Object} view The workflow, as the server describes it.
   */
  set process(view) {
    this._process = view;
    this.#drawLive();
  }

  /**
   * Take the harness's newest turn.
   *
   * @param {?Object} turn The turn, with the text written so far.
   */
  set live(turn) {
    this._live = turn;
    this.#drawLive();
  }

  /** The model that gets the next post: the one a person picked, the one that answered last, or the default. */
  get model() {
    return this.picked?.model || this.#last("model") || this.settings?.default;
  }

  /** The harness that gets the next post, chosen in the same way. */
  get harness() {
    return this.picked?.harness || this.#last("harness") || this.settings?.harness;
  }

  /**
   * Find who answered the newest post.
   *
   * @param {string} what `model` or `harness`.
   * @returns {string|undefined} Its id.
   */
  #last(what) {
    return this.state?.log.findLast((entry) => entry[what])?.[what];
  }

  /** Whether an answer is on its way. */
  get busy() {
    return Boolean(this.waiting || this.state?.busy);
  }

  /**
   * Send a post.
   *
   * @param {string} text What to send. The default is what stands in the box.
   */
  async #submit(text = this.input.value.trim()) {
    if (!text || this.busy) return;
    const { view, chat, model, harness } = this;
    this.waiting = { text, number: Infinity, harness };
    this.note = "";
    this.input.value = "";
    this.live = null;
    this.#draw();
    try {
      const sent = await api("/api/chat/posts", { method: "POST", body: { view, chat, text, model, harness } });
      this.waiting = { text, number: sent.number, harness };
      this.chats[view] = sent.chat;
      this.#changed();
      this.#select(sent.number);
    } catch (error) {
      this.waiting = null;
      this.note = `Not sent: ${error.message}`;
      this.input.value = text;
    }
    this.#draw();
  }

  /** Stop the answer that is on its way. */
  async #halt() {
    await api(`/api/chat/${this.view}/${this.chat}/stop`, { method: "POST" });
    await this.refresh();
  }

  /**
   * Show how one post was answered.
   *
   * @param {number} number The post's number.
   */
  #select(number) {
    this.selected = number;
    this.#mark();
    this.dispatchEvent(
      new CustomEvent("post", { detail: { view: this.view, chat: this.chat, number }, bubbles: true }),
    );
  }

  /** Tell the page which conversation is shown, whether it is busy, and which harness has its newest post. */
  #changed() {
    const { view, chat, busy } = this;
    const harness = this.waiting?.harness || this.#last("harness") || "";
    this.dispatchEvent(new CustomEvent("chat", { detail: { view, chat, busy, harness }, bubbles: true }));
  }

  /** Draw the conversation again, if it changed. */
  #draw() {
    if (!this.settings) return;
    this.#drawSwitch();
    this.#drawChoices();
    const entries = this.state?.log || [];
    const key = JSON.stringify([this.view, this.chat, entries.length, this.waiting?.text, this.busy]);
    if (key !== this.drawn) {
      this.drawn = key;
      const bubbles = entries.map((entry) => this.#bubble(entry));
      if (this.waiting) bubbles.push(el("div", "bubble user", this.waiting.text));
      this.liveBubble = this.busy ? el("div", "bubble assistant live") : null;
      if (!bubbles.length) bubbles.push(this.#welcome());
      render(this.log, ...bubbles, this.liveBubble);
      this.#mark();
      this.#drawLive();
      this.log.scrollTop = this.log.scrollHeight;
    }
    const ended = this.state && !this.state.open;
    this.send.disabled = this.busy || ended;
    this.send.classList.toggle("hidden", this.busy);
    this.halt.classList.toggle("hidden", !this.state?.busy);
    this.status.textContent = this.note || (ended ? "This conversation has ended. Start a new one." : "");
  }

  /** Draw the switch between the two views. */
  #drawSwitch() {
    if (this.switch.dataset.view === this.view) return;
    this.switch.dataset.view = this.view;
    const row = el("div", "switch");
    for (const [view, { label }] of Object.entries(VIEWS)) {
      const choice = button(label, view === this.view ? "chosen" : "", () => this.open(view, this.chats[view] || null));
      choice.setAttribute("aria-pressed", String(view === this.view));
      row.append(choice);
    }
    render(this.switch, row, el("p", "small", VIEWS[this.view].says));
  }

  /** Draw the lists of harnesses and models, with the ones that answer next. */
  #drawChoices() {
    const { harness, model } = this;
    const { harnesses, models } = this.settings;
    const key = `${harness} ${model}`;
    if (this.choices.dataset.key === key) return;
    this.choices.dataset.key = key;
    const pick = (what) => (id) => {
      this.picked = { ...this.picked, [what]: id };
      this.#drawChoices();
    };
    render(
      this.choices,
      choice(harnessOptions(harnesses), harness, "The harness that answers the next post", pick("harness")),
      choice(modelOptions(models), model, "The model that answers the next post", pick("model")),
    );
    const detail = {
      harness: harnesses.find(({ id }) => id === harness),
      model: models.find(({ id }) => id === model),
    };
    this.dispatchEvent(new CustomEvent("answers", { detail, bubbles: true }));
  }

  /** Draw the answer as it is being written, or the question that waits for a person. */
  #drawLive() {
    if (!this.liveBubble) return;
    const atEnd = this.log.scrollTop + this.log.clientHeight >= this.log.scrollHeight - 40;
    const process = this._process;
    const decision = process?.nodes.find((node) => node.options?.length);
    const text = this._live?.text || "";
    const key = JSON.stringify([text, decision?.label, doing(process)]);
    if (key === this.liveBubble.dataset.key) return;
    this.liveBubble.dataset.key = key;
    render(
      this.liveBubble,
      text ? prose(text) : null,
      decision ? this.#approval(decision, process.id) : el("div", "doing small", doing(process)),
    );
    if (atEnd) this.log.scrollTop = this.log.scrollHeight;
  }

  /**
   * Draw the buttons for something the agent asks to do.
   *
   * @param {Object} node The open decision.
   * @param {string} workflowId The workflow that waits for it.
   * @returns {HTMLElement} The question with its buttons.
   */
  #approval(node, workflowId) {
    const card = el("div", "decide");
    card.append(el("p", "", node.label));
    const row = el("div", "row");
    for (const option of node.options) {
      row.append(
        button(option[0].toUpperCase() + option.slice(1), option === "approve" ? "primary" : "danger", () =>
          api(`/api/workflows/${encodeURIComponent(workflowId)}/decide`, { method: "POST", body: { choice: option } }),
        ),
      );
    }
    card.append(row);
    return card;
  }

  /**
   * Draw one entry of the conversation.
   *
   * @param {Object} entry Who said it, and what.
   * @returns {HTMLElement} The bubble.
   */
  #bubble(entry) {
    const bubble = el("div", `bubble ${entry.kind}`);
    bubble.append(entry.kind === "assistant" ? prose(entry.text || "(no text)") : entry.text);
    if (entry.kind !== "user" && this.#changedHands()) bubble.append(el("div", "small muted", this.#who(entry)));
    if (entry.kind !== "user") {
      bubble.dataset.post = entry.post;
      bubble.title = "Show how this answer was worked out";
      bubble.addEventListener("click", () => this.#select(entry.post));
    }
    return bubble;
  }

  /** Whether more than one harness or model has answered in this conversation. */
  #changedHands() {
    const answered = this.state.log.filter(({ kind }) => kind !== "user").map(({ harness, model }) => harness + model);
    return new Set(answered).size > 1;
  }

  /**
   * Say who gave an answer.
   *
   * @param {Object} entry The answer.
   * @returns {string} The harness and the model.
   */
  #who({ harness, model }) {
    const { harnesses, models } = this.settings;
    return [harness && nameOf(harnesses, harness), model && nameOf(models, model)].filter(Boolean).join(" with ");
  }

  /**
   * Draw the sample posts, for a conversation that is still empty.
   *
   * @returns {HTMLElement} The samples.
   */
  #welcome() {
    const box = el("div", "welcome");
    for (const sample of this.settings.samples) box.append(button(sample, "sample", () => this.#submit(sample)));
    return box;
  }

  /** Highlight the answer that is shown in the other panels. */
  #mark() {
    this.log
      .querySelectorAll("[data-post]")
      .forEach((bubble) => bubble.classList.toggle("selected", Number(bubble.dataset.post) === this.selected));
  }
}

/**
 * Say what the agent is doing.
 *
 * @param {?Object} process Its workflow, as the server describes it.
 * @returns {string} A few words.
 */
function doing(process) {
  if (!process) return "starting";
  const retrying = process.nodes.find((node) => node.state === "retrying");
  if (retrying) return `attempt ${retrying.attempt}: ${retrying.detail || process.stage}`;
  return process.stage || "working";
}

customElements.define("chat-panel", ChatPanel);
