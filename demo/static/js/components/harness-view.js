/**
 * <harness-view>: what the agent harness is doing at this moment, turn by turn: the text as the model writes it, the
 * tools it uses and what they print. It is read from the harness, not from Temporal, and none of it is stored.
 *
 * `follow(view, chat)` chooses the conversation, and `asks` names the harness that has its newest post. Set `busy` while
 * it is being answered, and it looks more often.
 * Fires "live" with the turns of the newest post when something changed.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, every } from "../lib/api.js";
import { el, prose, render } from "../lib/dom.js";

const TOOL_STATE = {
  completed: "",
  error: "failed",
  running: "running",
  streaming: "being written",
  asks: "waits for a person",
};

/** The turns of the newest post, as the harness has them now. */
class HarnessView extends HTMLElement {
  /** Say that nothing happened yet. */
  connectedCallback() {
    this.#say("The agent's turns appear here as they happen.");
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /**
   * Show another conversation.
   *
   * @param {string} view `inside` or `outside`.
   * @param {?string} chat The conversation's id.
   */
  follow(view, chat) {
    this.stop?.();
    this.last = "";
    if (!chat) {
      this.#say("The agent's turns appear here as they happen.");
      return;
    }
    this.path = `/api/chat/${view}/${chat}/live`;
    let tick = 0;
    this.stop = every(300, () => (this.busy || tick++ % 8 === 0 ? this.#refresh() : null));
  }

  /** Ask for the turns, and redraw if they changed. */
  async #refresh() {
    const path = this.path;
    const live = await api(`${path}?harness=${this.asks ?? ""}`);
    const text = JSON.stringify(live);
    if (path !== this.path || text === this.last) return;
    this.last = text;
    this.dispatchEvent(new CustomEvent("live", { detail: live.turns, bubbles: true }));
    if (!live.running) {
      this.#say("The harness is not running. It is being started again.");
      return;
    }
    if (!live.turns.length) {
      this.#say("Nothing yet.");
      return;
    }
    const atEnd = this.scrollTop + this.clientHeight >= this.scrollHeight - 40;
    render(this, ...live.turns.map((turn, index) => this.#turn(turn, index + 1)));
    if (atEnd) this.scrollTop = this.scrollHeight;
  }

  /**
   * Draw one turn: what the model thinks, says and does.
   *
   * @param {Object} turn The turn.
   * @param {number} number Its number, from 1.
   * @returns {HTMLElement} The turn.
   */
  #turn(turn, number) {
    const box = el("section");
    const title = el("div", "row");
    title.append(
      el("b", "", `Turn ${number}`),
      turn.error
        ? el("span", "badge warn", "cut off")
        : el("span", `badge ${turn.done ? "done" : "running"}`, turn.done ? "done" : "working"),
    );
    box.append(title);
    if (turn.thinking) box.append(el("div", "thinking", turn.thinking));
    if (turn.text) box.append(prose(turn.text));
    for (const tool of turn.tools) box.append(this.#tool(tool));
    if (turn.tokens_in)
      box.append(
        el(
          "div",
          "small muted",
          `${turn.tokens_in.toLocaleString()} tokens in, ${turn.tokens_out.toLocaleString()} out`,
        ),
      );
    return box;
  }

  /**
   * Draw one tool the model used.
   *
   * @param {Object} tool The tool, its input and its output.
   * @returns {HTMLElement} The tool.
   */
  #tool(tool) {
    const box = el("div", "tool");
    const line = el("div", "row");
    line.append(el("span", "label", tool.name), el("code", "", tool.input));
    if (TOOL_STATE[tool.state])
      line.append(el("span", `badge ${tool.state === "error" ? "warn" : "running"}`, TOOL_STATE[tool.state]));
    box.append(line);
    if (tool.output) box.append(el("pre", "", tool.output.trimEnd()));
    return box;
  }

  /**
   * Show one sentence instead of turns.
   *
   * @param {string} text The sentence.
   */
  #say(text) {
    render(this, el("p", "muted small", text));
  }
}

customElements.define("harness-view", HarnessView);
