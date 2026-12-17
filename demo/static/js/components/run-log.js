/**
 * <run-log>: one demonstration as it runs: the question, the answer it proves, the narration line by line,
 * a progress bar, a chart or a table when there is one, and any button the run offers. Set `runId` to follow a run.
 * Fires "workflow" with the run's workflow id as soon as it has one.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, every } from "../lib/api.js";
import { button, clock, el, linked, render } from "../lib/dom.js";
import "./run-chart.js";

/** The narration of one run. */
class RunLog extends HTMLElement {
  /** Say what to do first, until there is a run. */
  connectedCallback() {
    if (!this.runId) render(this, el("p", "muted", "Choose a question on the left and press its button."));
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /**
   * Follow another run.
   *
   * @param {string} id The run's id.
   */
  set runId(id) {
    this.stop?.();
    this._runId = id;
    this.shown = 0;
    this.workflow = null;
    this.list = el("ol");
    this.stop = every(700, () => this.refresh());
  }

  /** The id of the run that is followed. */
  get runId() {
    return this._runId;
  }

  /** Ask how the run stands, and add what is new. */
  async refresh() {
    const run = await api(`/api/runs/${this._runId}`);
    if (!this.head || this.head.dataset.run !== run.id) this.#build(run);
    const title = el("div", "row");
    title.append(el("span", "question", run.question), el("span", `badge ${run.state}`, run.state));
    render(this.head, title, el("p", "answer", run.answer));
    this.#actions(run);
    this.#progress(run.progress);
    this.chart.show(run.chart);
    this.#table(run.table);
    for (const line of run.lines.slice(this.shown)) {
      const item = el("li", line.kind);
      item.append(el("time", "", clock(new Date(line.t * 1000))), linked(line.text));
      this.list.append(item);
      this.list.scrollTop = this.list.scrollHeight;
    }
    this.shown = run.lines.length;
    if (run.workflow_id && run.workflow_id !== this.workflow) {
      this.workflow = run.workflow_id;
      this.dispatchEvent(new CustomEvent("workflow", { detail: run.workflow_id, bubbles: true }));
    }
    if (run.state !== "running") this.stop();
  }

  /**
   * Make the parts that a run fills.
   *
   * @param {Object} run The run.
   */
  #build(run) {
    this.head = el("div");
    this.head.dataset.run = run.id;
    this.actions = el("div", "actions row");
    this.progress = el("div", "progress hidden");
    this.progress.append(el("div", "fill"), el("span", "text"));
    this.chart = el("run-chart");
    this.table = el("div", "results");
    this.tableText = "";
    render(this, this.head, this.actions, this.progress, this.chart, this.table, this.list);
  }

  /**
   * Draw the buttons the run offers.
   *
   * They are redrawn only when the offer changes, so a button is never replaced under the pointer.
   *
   * @param {Object} run The run.
   */
  #actions(run) {
    const offer = JSON.stringify([run.id, run.actions]);
    if (offer === this.offer) return;
    this.offer = offer;
    render(
      this.actions,
      ...run.actions.map((action, index) =>
        button(action.label, index === 0 ? "primary" : "", () =>
          api(`/api/runs/${run.id}/actions/${action.id}`, { method: "POST" }),
        ),
      ),
    );
  }

  /**
   * Draw the run's table, if it has one.
   *
   * @param {?{columns: string[], rows: string[][]}} table The table.
   */
  #table(table) {
    if (!table) {
      render(this.table);
      return;
    }
    const text = JSON.stringify(table);
    if (text === this.tableText) return;
    this.tableText = text;
    const element = el("table");
    const head = el("tr");
    table.columns.forEach((title) => head.append(el("th", "", title)));
    element.append(el("thead"), el("tbody"));
    element.tHead.append(head);
    for (const cells of table.rows) {
      const row = el("tr");
      cells.forEach((text) => row.append(el("td", "", text)));
      element.tBodies[0].append(row);
    }
    render(this.table, element);
  }

  /**
   * Draw the progress bar, if there is progress to show.
   *
   * @param {?Object} progress How many are done, of how many, and how fast.
   */
  #progress(progress) {
    this.progress.classList.toggle("hidden", !progress);
    if (!progress) return;
    const { done, total, unit, elapsed, per_second: perSecond } = progress;
    this.progress.querySelector(".fill").style.width = `${(100 * done) / total}%`;
    this.progress.querySelector(".text").textContent =
      `${done} of ${total} ${unit} · ${elapsed} s · ${perSecond} per second`;
  }
}

customElements.define("run-log", RunLog);
