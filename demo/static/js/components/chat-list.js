/**
 * <chat-list>: the conversations with the agent that Temporal still has, newest first. Pressing one fires
 * "open-chat" with { view, chat }. Set `selected` to the same two values to highlight one.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, every } from "../lib/api.js";
import { button, day, el, render } from "../lib/dom.js";

/** The history of conversations. */
class ChatList extends HTMLElement {
  /** Start asking for the conversations. */
  connectedCallback() {
    this.stop = every(3000, () => this.refresh());
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /**
   * Highlight the conversation that is open.
   *
   * @param {{view: string, chat: ?string}} opened Its view and id.
   */
  set selected({ view, chat }) {
    this.opened = `${view} ${chat}`;
    this.#mark();
  }

  /** Ask for the conversations, and redraw if they changed. */
  async refresh() {
    const chats = await api("/api/chat/conversations");
    const text = JSON.stringify(chats);
    if (text === this.last) return;
    this.last = text;
    const list = el("ol");
    list.append(...chats.map((chat) => this.#entry(chat)));
    render(this, chats.length ? list : el("p", "muted small", "Your conversations are listed here."));
    this.#mark();
  }

  /**
   * Draw one conversation.
   *
   * @param {Object} entry Its view, id, title, beginning and state.
   * @returns {HTMLElement} The list item.
   */
  #entry({ view, chat, title, started, open }) {
    const item = el("li");
    const choice = button("", "", () => {
      this.dispatchEvent(new CustomEvent("open-chat", { detail: { view, chat }, bubbles: true }));
    });
    choice.dataset.chat = `${view} ${chat}`;
    choice.title = title;
    const facts = [day(started), view === "inside" ? "from inside" : "from outside", open ? "" : "ended"];
    choice.append(el("span", "title", title), el("span", "small muted", facts.filter(Boolean).join(" · ")));
    item.append(choice);
    return item;
  }

  /** Highlight the open conversation's entry. */
  #mark() {
    this.querySelectorAll("[data-chat]").forEach((choice) =>
      choice.toggleAttribute("aria-current", choice.dataset.chat === this.opened),
    );
  }
}

customElements.define("chat-list", ChatList);
