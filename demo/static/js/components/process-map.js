/**
 * <process-map>: a business process as boxes, and where the watched run is on them.
 *
 * Each box is one step of the process, the steps still ahead included. Its colour says how the run went there: done,
 * here (the step that runs now), paused (waiting for a message, for time or for a person), being tried again, failed,
 * stopped, still ahead, or skipped (the run went another way). The first row is the way a run goes when all is well;
 * the rows below are the other ways, such as taking back what was done.
 *
 * It asks for nothing itself: it draws the map that the server puts in each view <process-view> fetches
 * (`demo/maps.py`), and hides itself for a process that has no map.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { el, render } from "../lib/dom.js";

/** How each state is written under a box and in the legend. */
const STATE = {
  done: "done",
  here: "here now",
  paused: "paused",
  retrying: "trying again",
  failed: "failed",
  stopped: "stopped",
  ahead: "ahead",
  skipped: "not taken",
};

/** The small word above a box's title for each kind of step. */
const KIND = { step: "", wait: "WAIT", person: "PERSON", loop: "LOOP" };

/** The map of the process that the page watches. */
class ProcessMap extends HTMLElement {
  /** Listen for the views that a <process-view> on the page fetches. */
  connectedCallback() {
    this.panel = this.closest("section.panel");
    this.show(false);
    this.listener = (event) => this.draw(event.detail?.map);
    document.addEventListener("process-change", this.listener);
  }

  /** Stop listening when the element leaves the page. */
  disconnectedCallback() {
    document.removeEventListener("process-change", this.listener);
  }

  /**
   * Draw a map, or hide the element when there is none.
   *
   * @param {object|null|undefined} map The map with a state for each box, as `demo/maps.py` makes it.
   */
  draw(map) {
    this.show(Boolean(map));
    if (!map) return;
    const grid = el("div", "map-grid");
    grid.style.gridTemplateColumns = `max-content repeat(${map.columns}, minmax(5.5rem, 1fr))`;
    map.lanes.forEach((title, lane) => {
      const name = el("div", "map-lane", title);
      name.style.gridRow = String(lane + 1);
      grid.append(name);
      for (let column = 1; column <= map.columns; column += 1) {
        const boxes = map.boxes.filter((box) => box.lane === lane && box.column === column);
        if (!boxes.length) continue;
        const cell = el("div", `map-cell${lane === 0 && column < map.columns ? " onward" : ""}`);
        cell.style.gridRow = String(lane + 1);
        cell.style.gridColumn = String(column + 1);
        cell.append(...boxes.map((box) => this.box(box)));
        grid.append(cell);
      }
    });
    render(this, el("div", "map-title", map.title), grid, this.legend(map));
  }

  /**
   * Show or hide the map, and the panel it sits in with it.
   *
   * @param {boolean} shown Whether there is a map to show.
   */
  show(shown) {
    this.hidden = !shown;
    if (this.panel) this.panel.hidden = !shown;
  }

  /**
   * Make one box.
   *
   * @param {object} box The box and how the run went there.
   * @returns {HTMLElement} The box.
   */
  box(box) {
    const node = el("div", `map-box ${box.state} ${box.kind}`);
    node.title = box.detail || box.title;
    if (KIND[box.kind]) node.append(el("span", "map-kind", KIND[box.kind]));
    node.append(el("span", "map-name", box.title));
    const notes = [STATE[box.state] ?? box.state];
    if (box.count > 1) notes.push(`×${box.count}`);
    if (box.attempt > 1 && box.state !== "done") notes.push(`try ${box.attempt}`);
    node.append(el("span", "map-state", notes.join(" · ")));
    return node;
  }

  /**
   * Make the legend: only the states this map shows, in a fixed order.
   *
   * @param {object} map The map.
   * @returns {HTMLElement} The legend.
   */
  legend(map) {
    const shown = new Set(map.boxes.map((box) => box.state));
    const legend = el("div", "map-legend");
    for (const [state, words] of Object.entries(STATE)) {
      if (!shown.has(state)) continue;
      const item = el("span", "map-key");
      item.append(el("span", `map-swatch ${state}`), document.createTextNode(words));
      legend.append(item);
    }
    return legend;
  }
}

customElements.define("process-map", ProcessMap);
