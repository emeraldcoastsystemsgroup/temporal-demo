/**
 * <live-controls>: the buttons of the live code page, one sentence that says where the run is, and under it what a
 * model recommended, with the checks on it.
 *
 * Fires "started" when a run was started, and "changed" after every other button.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api } from "../lib/api.js";
import { button, el, render } from "../lib/dom.js";

/** The word in front of the sentence, for each state of a run. */
const STATE = {
  working: "Running",
  retrying: "Retrying",
  person: "Waiting",
  nobody: "No worker",
  stuck: "Stuck",
  done: "Finished",
  failed: "Failed",
};

/** The row of buttons, the sentence and the advice. */
class LiveControls extends HTMLElement {
  #last = "";
  #badge = null;
  #sentence = null;

  /**
   * Show the buttons that fit the page's state.
   *
   * They are drawn again only when that state changes, so a press is never lost.
   *
   * @param {Object} data The page's data.
   */
  set data(data) {
    const { run, workers, switch: outside, has_bug: hasBug, story } = data;
    const text = JSON.stringify([run && [run.options, run.id, run.advice], workers, outside, hasBug]);
    if (text !== this.#last) {
      this.#last = text;
      this.#sentence = el("span", "sentence");
      this.#badge = el("span", "badge");
      const says = el("div", "says");
      says.append(this.#badge, this.#sentence, this.#answers(run));
      render(this, this.#buttons(data), says, advice(run?.advice));
    }
    this.#badge.textContent = run ? STATE[run.state] : "Ready";
    this.#badge.className = `badge ${run?.state ?? ""}`;
    this.#sentence.textContent = run?.sentence ?? `Press a blue button, and watch the code of one ${story.noun} run.`;
  }

  /** Show why the page has no data. */
  set failed(reason) {
    this.#last = "";
    render(this, el("p", "sentence bad", reason));
  }

  /**
   * Draw the row of buttons.
   *
   * @param {Object} data The page's data.
   * @returns {HTMLElement} The row.
   */
  #buttons({ story, workers, switch: outside, has_bug: hasBug }) {
    const row = el("div", "buttons");
    const address = `/api/live/${story.name}`;
    const staying = workers.filter((worker) => !worker.leaving);
    const names = staying.map((worker) => worker.name).join(", ");
    const kill = this.#button("Kill the worker", "danger", `${address}/workers/kill`);
    kill.disabled = !staying.length;
    row.append(
      ...story.buttons.map(({ choice, label }) =>
        this.#button(label, "primary", `${address}/runs`, { choice }, "started"),
      ),
      el("span", "divider"),
      kill,
      this.#button("Start a worker", staying.length ? "" : "primary", `${address}/workers`),
      this.#button(`Switch the ${outside.name} ${outside.off ? "on" : "off"}`, "", `${address}/switch`, {
        off: !outside.off,
      }),
      this.#button(hasBug ? "Repair the bug" : "Add a bug", "", `${address}/bug`, { on: !hasBug }),
      el("span", "small muted push", staying.length ? `Workers: ${names}` : "No worker is running"),
    );
    return row;
  }

  /**
   * Draw the choices of a run that waits for a person.
   *
   * @param {Object|null} run The run.
   * @returns {HTMLElement} The buttons, or an empty box.
   */
  #answers(run) {
    const row = el("span", "row");
    for (const [index, choice] of (run?.options ?? []).entries()) {
      const label = choice[0].toUpperCase() + choice.slice(1);
      row.append(this.#button(label, index ? "" : "primary", `/api/workflows/${run.id}/decide`, { choice }));
    }
    return row;
  }

  /**
   * Make a button that sends one request.
   *
   * @param {string} label The button's text.
   * @param {string} style Its classes.
   * @param {string} address Where the request goes.
   * @param {Object} body What it says.
   * @param {string} event What this element fires afterwards.
   * @returns {HTMLButtonElement} The button.
   */
  #button(label, style, address, body = {}, event = "changed") {
    return button(label, style, async () => {
      await api(address, { method: "POST", body });
      this.dispatchEvent(new CustomEvent(event));
    });
  }
}

/**
 * Draw what the model recommended.
 *
 * @param {Object|null} said What it says, why, and the checks on it.
 * @returns {HTMLElement|null} The line, or null when no model answered.
 */
function advice(said) {
  if (!said) return null;
  const line = el("div", "advice");
  line.append(el("b", "", `The model: ${said.says}. `), el("span", "", said.why));
  for (const { text, ok } of said.checks) line.append(el("span", `check ${ok ? "ok" : "no"}`, text));
  return line;
}

customElements.define("live-controls", LiveControls);
