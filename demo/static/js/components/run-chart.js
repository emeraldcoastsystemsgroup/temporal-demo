/**
 * <run-chart>: how a run's numbers changed, one line in each panel, all on the same time axis. Each number has a scale of
 * its own, so they stand above one another and never share one. The pointer shows every number at that moment, and the
 * numbers are also there as a table.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { el, render } from "../lib/dom.js";

const HEIGHT = 70;
const LEFT = 40;
const RIGHT = 12;
const TOP = 6;
const BOTTOM = 8;
/** The distances between two marks on the time axis, in seconds. */
const STEPS = [1, 2, 5, 10, 15, 30, 60, 120, 300];

/**
 * Make an element of a drawing.
 *
 * @param {string} tag The element's name.
 * @param {Object<string, string|number>} attributes Its attributes.
 * @param {string} [text] Its text.
 * @returns {SVGElement} The element.
 */
function draw(tag, attributes, text) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  if (text !== undefined) node.textContent = text;
  return node;
}

/**
 * Round a highest value up to one that reads well on a scale.
 *
 * @param {number} value The highest value.
 * @returns {number} 1, 2, 4, 5, 6, 8 or 10 times a power of ten.
 */
function roundUp(value) {
  const size = 10 ** Math.floor(Math.log10(Math.max(value, 1)));
  return [1, 2, 4, 5, 6, 8, 10].map((step) => step * size).find((step) => step >= value);
}

/** The panels, and the numbers under the pointer. */
class RunChart extends HTMLElement {
  #text = "";
  #panels = [];
  #marks = [];

  /**
   * Draw the numbers of a run, or nothing when it has none.
   *
   * @param {?{panels: {title: string, points: number[][]}[]}} chart The lines: each point is [seconds, value].
   */
  show(chart) {
    const text = JSON.stringify(chart ?? null);
    if (text === this.#text) return;
    this.#text = text;
    this.#panels = chart?.panels ?? [];
    this.#marks = [];
    if (!this.#panels.length) {
      render(this);
      return;
    }
    const times = this.#panels.flatMap(({ points }) => points.map(([seconds]) => seconds));
    this.from = Math.min(...times);
    this.until = Math.max(...times, this.from + 10);
    this.wide = Math.max(this.clientWidth, 320);
    this.hint = el("div", "hint hidden");
    const open = this.querySelector("details")?.open;
    const table = this.#table();
    table.open = Boolean(open);
    render(this, ...this.#panels.map((panel) => this.#panel(panel)), this.#axis(), this.hint, table);
    this.onpointermove = (event) => this.#point(event);
    this.onpointerleave = () => this.#point(null);
  }

  /**
   * Find the place of a moment on the time axis.
   *
   * @param {number} seconds The moment.
   * @returns {number} The distance from the left, in pixels.
   */
  #across(seconds) {
    return LEFT + ((seconds - this.from) / (this.until - this.from)) * (this.wide - LEFT - RIGHT);
  }

  /**
   * Draw one panel: its title with the newest value, its scale and its line.
   *
   * @param {{title: string, points: number[][]}} panel The panel.
   * @returns {HTMLElement} The panel.
   */
  #panel({ title, points }) {
    const most = roundUp(Math.max(...points.map(([, value]) => value)));
    const up = (value) => TOP + (1 - value / most) * (HEIGHT - TOP - BOTTOM);
    const box = el("div", "panel-line");
    const head = el("div", "small");
    head.append(el("span", "muted", title), el("strong", "", points.at(-1)[1]));
    const label = `${title}: ${points.length} values, the highest ${Math.max(...points.map(([, value]) => value))}`;
    const art = draw("svg", { width: this.wide, height: HEIGHT, role: "img", "aria-label": label });
    for (const value of [0, most]) {
      art.append(draw("line", { class: "grid", x1: LEFT, x2: this.wide - RIGHT, y1: up(value), y2: up(value) }));
      art.append(draw("text", { class: "scale", x: LEFT - 6, y: up(value) + 4, "text-anchor": "end" }, value));
    }
    const path = points.map(([seconds, value]) => `${this.#across(seconds)},${up(value)}`).join(" ");
    const [lastSeconds, lastValue] = points.at(-1);
    const cross = draw("line", { class: "cross", y1: 0, y2: HEIGHT, x1: -9, x2: -9 });
    art.append(
      draw("polyline", { class: "line", points: path }),
      draw("circle", { class: "end", r: 4, cx: this.#across(lastSeconds), cy: up(lastValue) }),
      cross,
    );
    this.#marks.push(cross);
    box.append(head, art);
    return box;
  }

  /** Draw the time axis under the panels. */
  #axis() {
    const art = draw("svg", { width: this.wide, height: 18, "aria-hidden": "true" });
    const step = STEPS.find((one) => (this.until - this.from) / one <= 8) ?? 600;
    for (let seconds = Math.ceil(this.from / step) * step; seconds <= this.until; seconds += step) {
      art.append(
        draw("text", { class: "scale", x: this.#across(seconds), y: 13, "text-anchor": "middle" }, `${seconds} s`),
      );
    }
    return art;
  }

  /**
   * Show every number at the moment under the pointer.
   *
   * @param {?PointerEvent} event Where the pointer is, or null when it has left.
   */
  #point(event) {
    const across = event ? event.clientX - this.getBoundingClientRect().left : -1;
    const inside = across >= LEFT && across <= this.wide - RIGHT;
    this.hint.classList.toggle("hidden", !inside);
    for (const mark of this.#marks) for (const end of ["x1", "x2"]) mark.setAttribute(end, inside ? across : -9);
    if (!inside) return;
    const seconds = this.from + ((across - LEFT) / (this.wide - LEFT - RIGHT)) * (this.until - this.from);
    const said = this.#panels.map(({ title, points }) => `${title}: ${this.#at(points, seconds)}`);
    this.hint.textContent = [`${seconds.toFixed(0)} s`, ...said].join("  ·  ");
  }

  /**
   * Find a line's value at a moment: the last one before it.
   *
   * @param {number[][]} points The line.
   * @param {number} seconds The moment.
   * @returns {number} The value.
   */
  #at(points, seconds) {
    return (points.findLast(([when]) => when <= seconds) ?? points[0])[1];
  }

  /** Write the numbers as a table, closed until somebody wants it. */
  #table() {
    const box = el("details", "small");
    const table = el("table");
    const head = el("tr");
    head.append(el("th", "", "Seconds"), ...this.#panels.map(({ title }) => el("th", "", title)));
    const rows = this.#panels[0].points.map(([seconds]) => {
      const row = el("tr");
      row.append(el("td", "", seconds), ...this.#panels.map(({ points }) => el("td", "", this.#at(points, seconds))));
      return row;
    });
    table.append(head, ...rows);
    box.append(el("summary", "muted", "The numbers"), table);
    return box;
  }
}

customElements.define("run-chart", RunChart);
