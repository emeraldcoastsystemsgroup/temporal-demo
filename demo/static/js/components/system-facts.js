/**
 * <system-facts>: what every system's own database holds about one process, side by side. Set `workflowId`.
 * The systems are asked directly; the workflow is not.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, every } from "../lib/api.js";
import { el, render } from "../lib/dom.js";

/** One box for each system, with what it holds and the state of it. */
class SystemFacts extends HTMLElement {
  /** Say what will be shown here. */
  connectedCallback() {
    this.#say("Start a process to see what each system holds about it.");
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /**
   * Show another process.
   *
   * @param {string} id The workflow's id.
   */
  set workflowId(id) {
    if (id === this.process) return;
    this.process = id;
    this.drawn = "";
    this.stop?.();
    this.stop = every(1200, () => this.refresh());
  }

  /** Ask the systems again, and redraw if an answer changed. */
  async refresh() {
    const asked = this.process;
    const systems = await api(`/api/systems/facts/${encodeURIComponent(asked)}`);
    const text = JSON.stringify([asked, systems]);
    if (asked !== this.process || text === this.drawn) return;
    this.drawn = text;
    if (!systems.length) {
      this.#say(`Nothing yet about ${asked}.`);
      return;
    }
    render(
      this,
      el("p", "note small", asked),
      ...systems.map(({ title, rows }) => {
        const box = el("section");
        box.append(
          el("div", "label", title),
          ...rows.map(({ what, state }) => {
            const row = el("div", "fact");
            row.append(el("span", "", what), el("span", "badge", state));
            return row;
          }),
        );
        return box;
      }),
    );
  }

  /**
   * Show one sentence instead of facts.
   *
   * @param {string} text The sentence.
   */
  #say(text) {
    render(this, el("p", "note", text));
  }
}

customElements.define("system-facts", SystemFacts);
