/**
 * <run-times>: the last runs, one bar each, all on the same scale: how long each took and what the time was spent on.
 *
 * Fires "select" with a run's id when its row is pressed.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { el, render } from "../lib/dom.js";

/** The parts of a bar, in order: the figure, its colour and its meaning. */
const PARTS = [
  ["work", "done", "doing the work"],
  ["person", "person", "waiting for a person"],
  ["timer", "timer", "waiting for a timer"],
  ["rest", "rest", "recovering"],
];

/** The list of bars. */
class RunTimes extends HTMLElement {
  #last = "";

  /**
   * Show the runs.
   *
   * @param {Object[]} runs The runs, newest first.
   * @param {string} selected The id of the run that the rest of the page shows.
   */
  show(runs, selected) {
    const text = JSON.stringify([runs, selected]);
    if (text === this.#last) return;
    this.#last = text;
    if (!runs.length) {
      render(this, el("p", "empty", "Nothing yet."));
      return;
    }
    const longest = Math.max(...runs.map((run) => run.figures.total), 1);
    const list = el("div", "run-times");
    for (const run of runs) list.append(this.#run(run, longest, run.id === selected));
    render(this, list, legend());
  }

  /**
   * Draw one run.
   *
   * @param {Object} run The run.
   * @param {number} longest The longest run's time, which fills the whole width.
   * @param {boolean} isSelected Whether the page shows this run.
   * @returns {HTMLElement} The row, a button.
   */
  #run(run, longest, isSelected) {
    const row = el("button", `run ${isSelected ? "selected" : ""}`);
    const track = el("span", "track");
    for (const [figure, style, meaning] of PARTS) {
      const part = el("span", `part ${style}`);
      part.style.width = `${(100 * run.figures[figure]) / longest}%`;
      part.title = `${run.figures[figure].toFixed(1)} s ${meaning}`;
      track.append(part);
    }
    row.append(
      el("span", "title", run.title),
      track,
      el("span", "took", `${run.figures.total.toFixed(1)} s`),
      el("span", "outcome", run.status === "running" ? "running" : run.outcome.split(",")[0]),
    );
    row.addEventListener("click", () => this.dispatchEvent(new CustomEvent("select", { detail: run.id })));
    return row;
  }
}

/** Explain the colours. */
function legend() {
  const line = el("p", "legend small muted");
  for (const [, style, meaning] of PARTS.filter(([figure]) => figure !== "timer"))
    line.append(el("i", `swatch ${style}`), `${meaning} `);
  return line;
}

customElements.define("run-times", RunTimes);
