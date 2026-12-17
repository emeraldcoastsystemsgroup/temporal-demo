/**
 * <process-list>: the recent demo processes. Clicking a row fires a "select" event with the workflow id.
 * Set `selected` to highlight one.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, every } from "../lib/api.js";
import { ago, el, render } from "../lib/dom.js";

/** A table of the newest processes. */
class ProcessList extends HTMLElement {
  /** Start asking for the processes. */
  connectedCallback() {
    this.stop = every(3000, () => this.refresh());
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /**
   * Highlight one process.
   *
   * @param {string} id The workflow's id.
   */
  set selected(id) {
    this._selected = id;
    this.#mark();
  }

  /** Ask for the newest processes and draw them. */
  async refresh() {
    const processes = await api(`/api/workflows?limit=${this.getAttribute("limit") || 15}`);
    const table = el("table");
    const head = el("tr");
    ["Process", "Type", "Status", "Started"].forEach((title) => head.append(el("th", "", title)));
    table.append(el("thead"), el("tbody"));
    table.tHead.append(head);
    table.tBodies[0].append(...processes.map((process) => this.#row(process)));
    render(this, processes.length ? table : el("p", "muted small", "No processes yet."));
    this.#mark();
  }

  /**
   * Draw one process as a row that can be chosen.
   *
   * @param {Object} process The process.
   * @returns {HTMLElement} The table row.
   */
  #row(process) {
    const row = el("tr");
    row.dataset.id = process.id;
    row.append(
      el("td", "mono", process.id),
      el("td", "", process.type),
      statusCell(process.status),
      el("td", "muted", ago(process.started)),
    );
    row.addEventListener("click", () => {
      this.selected = process.id;
      this.dispatchEvent(new CustomEvent("select", { detail: process.id, bubbles: true }));
    });
    return row;
  }

  /** Highlight the row of the chosen process. */
  #mark() {
    this.querySelectorAll("tr[data-id]").forEach((row) =>
      row.classList.toggle("active", row.dataset.id === this._selected),
    );
  }
}

/**
 * Make the cell that shows a status.
 *
 * @param {string} status The workflow's status.
 * @returns {HTMLElement} The table cell.
 */
function statusCell(status) {
  const box = el("td");
  box.append(el("span", `badge ${status}`, status));
  return box;
}

customElements.define("process-list", ProcessList);
