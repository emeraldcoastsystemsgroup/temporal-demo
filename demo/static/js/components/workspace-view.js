/**
 * <workspace-view>: the files in a conversation's workspace, the one folder the agent works in. Pressing a file shows
 * what is in it. They are read from this computer's disk, not from Temporal.
 *
 * `follow(view, chat)` chooses the conversation.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, every, request } from "../lib/api.js";
import { button, el, render } from "../lib/dom.js";

/** The files of one conversation. */
class WorkspaceView extends HTMLElement {
  /** Say what will be here. */
  connectedCallback() {
    this.#say("The files the agent makes appear here.");
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /**
   * Show another conversation's files.
   *
   * @param {string} view `inside` or `outside`.
   * @param {?string} chat The conversation's id.
   */
  follow(view, chat) {
    this.stop?.();
    this.last = "";
    this.name = "";
    if (!chat) {
      this.#say("The files the agent makes appear here.");
      return;
    }
    this.path = `/api/chat/${view}/${chat}/files`;
    this.stop = every(2000, () => this.#refresh());
  }

  /** Ask for the files, and redraw if they changed. */
  async #refresh() {
    const path = this.path;
    const found = await api(path);
    const text = JSON.stringify(found);
    if (path !== this.path || text === this.last) return;
    this.last = text;
    this.found = found;
    await this.#draw();
  }

  /** Draw the folder, its files, and the content of the chosen one. */
  async #draw() {
    const { workspace, files } = this.found;
    const list = el("ul");
    for (const { name, size } of files) {
      const item = el("li", "row");
      const open = button(name, "link mono", () => this.#choose(name));
      open.setAttribute("aria-expanded", String(name === this.name));
      item.append(open, el("span", "small muted push", `${size.toLocaleString()} bytes`));
      list.append(item);
    }
    const shown = files.some(({ name }) => name === this.name);
    const content = shown ? el("pre", "", await this.#read(this.name)) : null;
    const folder = el("p", "folder mono small muted", workspace);
    render(this, folder, files.length ? list : el("p", "muted small", "There are no files in it yet."), content);
  }

  /**
   * Show a file's content, or hide it when it is shown already.
   *
   * @param {string} name The file's name in the workspace.
   */
  async #choose(name) {
    this.name = name === this.name ? "" : name;
    await this.#draw();
  }

  /**
   * Read a file.
   *
   * @param {string} name The file's name in the workspace.
   * @returns {Promise<string>} Its text.
   */
  async #read(name) {
    const answer = await request(`${this.path}/${name.split("/").map(encodeURIComponent).join("/")}`);
    return answer.ok ? answer.text() : "It is not there any more.";
  }

  /**
   * Show one sentence instead of files.
   *
   * @param {string} text The sentence.
   */
  #say(text) {
    render(this, el("p", "muted small", text));
  }
}

customElements.define("workspace-view", WorkspaceView);
