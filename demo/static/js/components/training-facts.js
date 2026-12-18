/**
 * <training-facts>: what the table of a training run holds, and what the run holds, side by side. Set `workflowId`.
 * The table is asked through Delta Lake and the run through Temporal: neither knows what the other holds.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, every } from "../lib/api.js";
import { el, render } from "../lib/dom.js";

/** The versions of the data, and the checkpoints that were built on them. */
class TrainingFacts extends HTMLElement {
  /** Say what will be shown here. */
  connectedCallback() {
    this.#say("Start a run to see what its table holds, and what the run itself holds.");
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /**
   * Show another run.
   *
   * @param {string} id The workflow's id, which is the run's name.
   */
  set workflowId(id) {
    if (id === this.run) return;
    this.run = id;
    this.drawn = "";
    this.stop?.();
    this.stop = every(1200, () => this.refresh());
  }

  /** Ask the table and the run again, and redraw if an answer changed. */
  async refresh() {
    const asked = this.run;
    const held = await api(`/api/training/${encodeURIComponent(asked)}`);
    const text = JSON.stringify(held);
    if (asked !== this.run || text === this.drawn) return;
    this.drawn = text;
    if (!held.table.length && !held.record) {
      this.#say(`Nothing yet about ${asked}.`);
      return;
    }
    render(this, el("p", "note small", asked), this.#table(held), this.#record(held.record));
  }

  /**
   * Draw the versions of the table.
   *
   * @param {{table: Object[], record: ?Object}} held What was answered.
   * @returns {HTMLElement} One line for each version.
   */
  #table({ table, record }) {
    const box = el("section");
    box.append(el("div", "label", "The table, in Delta Lake"));
    for (const { version, operation, rows } of table) {
      const line = el("div", "fact");
      line.append(el("span", "", `version ${version} · ${operation.toLowerCase()} · ${rows} rows`));
      if (record?.version === version) line.append(el("span", "badge running", "the run reads this"));
      box.append(line);
    }
    box.append(el("p", "small muted", "Every version stays readable. The table does not know who trained on it."));
    return box;
  }

  /**
   * Draw the run's own record.
   *
   * @param {?Object} record The run's answer, or null while no worker answers for it.
   * @returns {HTMLElement} The steps kept, the rows left out, the checkpoints and each time the run went back.
   */
  #record(record) {
    const box = el("section");
    box.append(el("div", "label", "The run, in Temporal"));
    if (!record) {
      box.append(el("p", "small muted", "No worker answers for the run now."));
      return box;
    }
    const leftOut = record.left_out.length;
    box.append(
      this.#fact("steps kept", `${record.step} of ${record.steps}`),
      this.#fact("rows left out", leftOut ? `${leftOut}, from row ${record.left_out[0]}` : "none"),
      ...record.went_back.map((back) =>
        this.#fact(`went back: ${back.why}`, `step ${back.at_step} → ${back.back_to}`, "warn"),
      ),
      el("div", "label", "Checkpoints it can go back to"),
      ...record.checkpoints.map(([step, name]) => {
        const line = el("div", "fact");
        line.append(el("span", "", `after step ${step}`), el("span", "mono small", name));
        return line;
      }),
    );
    return box;
  }

  /**
   * Draw one line: what it is, and its value.
   *
   * @param {string} what What the line is about.
   * @param {string} value Its value.
   * @param {string} kind The badge's colour: empty, or `warn`.
   * @returns {HTMLElement} The line.
   */
  #fact(what, value, kind = "") {
    const line = el("div", "fact");
    line.append(el("span", "", what), el("span", `badge ${kind}`, value));
    return line;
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

customElements.define("training-facts", TrainingFacts);
