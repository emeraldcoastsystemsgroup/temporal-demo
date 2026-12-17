/**
 * <time-chart>: one run on a time axis. Every step has a row with each of its tries; under them is a row for each
 * worker process, so it shows who did the work and when nobody did, and one for the customers, which is red while they
 * got errors. Bars that are still open grow by themselves.
 *
 * A run may bring its own `sums`, a list of { label, seconds, style }; without them it needs `figures`. A row may bring
 * its own `seconds`; without them it is the time from its first bar to the end of its last. The attribute
 * `empty` is what it says when there is no run.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { el, render, short } from "../lib/dom.js";

/** The widths an axis may have while a run goes on, in seconds. */
const SPANS = [15, 20, 30, 45, 60, 90, 120, 180, 300, 600, 1200, 1800, 3600];
/** The distances between two marks on the axis, in seconds. */
const STEPS = [0.1, 0.2, 0.5, 1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 1200, 3600];
const MOST_MARKS = 9;

/** The chart, the sums above it and a note under it. */
class TimeChart extends HTMLElement {
  #open = [];
  #began = 0;
  #span = 15;
  #ahead = 0;

  /** Let open bars grow ten times a second. */
  connectedCallback() {
    this.timer = setInterval(() => this.#grow(), 100);
    this.show(null, 0);
  }

  /** Stop growing when the element leaves the page. */
  disconnectedCallback() {
    clearInterval(this.timer);
  }

  /**
   * Draw a run.
   *
   * @param {Object|null} run The run, or null when there is none.
   * @param {number} now The server's time, in seconds.
   */
  show(run, now) {
    this.#open = [];
    if (!run) {
      const hint = this.getAttribute("empty") || "Each step, each try and each wait appears here as it happens.";
      render(this, el("p", "empty", hint));
      return;
    }
    this.#ahead = now - Date.now() / 1000;
    this.#began = run.began;
    const long = (run.ended ?? now) - run.began;
    this.#span = run.ended ? Math.max(1, long * 1.02) : (SPANS.find((span) => span > long * 1.05) ?? long * 1.2);
    const grid = el("div", "chart");
    grid.append(...this.#axis());
    for (const row of run.rows) grid.append(...this.#row(row));
    if (run.health.length) grid.append(...this.#customers(run));
    if (run.workers.length) grid.append(el("div", "group", "Workers"));
    for (const worker of run.workers) grid.append(...this.#worker(worker, run));
    grid.append(this.#moments(run.moments));
    render(this, sums(run), grid, note(run));
    this.#grow();
  }

  /** Give every open bar its length as of now. */
  #grow() {
    const now = Date.now() / 1000 + this.#ahead;
    for (const { bar, began, clock } of this.#open) {
      bar.style.width = this.#share(Math.max(0, now - began));
      if (clock) clock.textContent = `${Math.max(0, now - began).toFixed(1)} s`;
    }
  }

  /** Turn seconds into a share of the axis. */
  #share(seconds) {
    return `${Math.min(100, (100 * seconds) / this.#span)}%`;
  }

  /**
   * Draw the axis: a mark and a line for every few seconds.
   *
   * @returns {HTMLElement[]} The parts of its row.
   */
  #axis() {
    const track = el("div", "track axis");
    const step = STEPS.find((one) => this.#span / one <= MOST_MARKS) ?? 3600;
    for (let at = 0; at <= this.#span * 0.97; at += step) {
      const mark = el("span", "mark", at < 120 ? `${Number(at.toFixed(1))} s` : `${at / 60} min`);
      mark.style.left = this.#share(at);
      track.append(mark);
    }
    return [el("div", "name"), track, el("div", "took")];
  }

  /**
   * Draw one bar.
   *
   * @param {{began: number, ended: ?number}} time When it began and ended. Without an end it grows.
   * @param {string} style The bar's class.
   * @param {string} hint What the pointer shows.
   * @returns {HTMLElement} The bar.
   */
  #bar({ began, ended }, style, hint) {
    const bar = el("span", `bar ${style}`);
    const from = Math.max(began, this.#began);
    bar.style.left = this.#share(from - this.#began);
    if (ended) bar.style.width = this.#share(ended - from);
    else this.#open.push({ bar, began: from });
    bar.title = hint + (ended ? ` (${(ended - from).toFixed(1)} s)` : "");
    return bar;
  }

  /**
   * Draw a step, a wait, a decision or a bug.
   *
   * @param {Object} row The row, as the server describes it.
   * @returns {HTMLElement[]} Its name, its bars and the time it took.
   */
  #row(row) {
    const track = el("div", "track");
    for (const segment of row.segments) track.append(this.#bar(segment, segment.state, segment.text || row.label));
    const began = row.segments[0].began;
    const ended = row.segments.at(-1).ended;
    const clock = el("span", "", ended ? short(row.seconds ?? ended - began) : "");
    if (!ended) this.#open.push({ bar: el("i"), began, clock });
    const took = el("div", "took");
    took.append(clock, row.tries > 1 ? el("b", "", ` ${row.tries} tries`) : "");
    const name = el("div", `name ${ended ? "" : "current"}`, row.label);
    if (row.error) name.append(el("span", "why", row.error));
    return [name, track, took];
  }

  /**
   * Draw when customers were served and when they got errors.
   *
   * @param {Object} run The run, whose end is the end of the picture.
   * @returns {HTMLElement[]} The heading and the row.
   */
  #customers(run) {
    const track = el("div", "track thin");
    for (const { began, ended, state } of run.health) {
      const isLast = ended === null || (!run.ended && began === run.health.at(-1).began);
      const hint = state === "failed" ? "customers get errors" : "customers are served";
      track.append(this.#bar({ began, ended: isLast ? null : ended }, state, hint));
    }
    const label = run.health.at(-1).state === "failed" ? "get errors" : "are served";
    return [el("div", "group", "Customers"), el("div", "name", "Checkout"), track, el("div", "took", label)];
  }

  /**
   * Draw one worker process: how long it lived while this run went on.
   *
   * @param {Object} worker The worker.
   * @param {Object} run The run, whose end is the end of the picture.
   * @returns {HTMLElement[]} The parts of its row.
   */
  #worker(worker, run) {
    const track = el("div", "track thin");
    const last = worker.ended ?? run.ended;
    const ended = last && run.ended ? Math.min(last, run.ended) : last;
    const style = worker.how === "killed" ? "worker killed" : "worker";
    track.append(this.#bar({ began: worker.began, ended }, style, `${worker.name} ${worker.how || "running"}`));
    return [el("div", "name mono", worker.name), track, el("div", "took", worker.how)];
  }

  /**
   * Draw what happened around the run as lines across the whole chart.
   *
   * @param {Object[]} moments When each happened, and what it was.
   * @returns {HTMLElement} The layer with the lines.
   */
  #moments(moments) {
    const layer = el("div", "moments");
    let last = null; // where the last low flag stands: one close behind it goes above it
    for (const moment of moments) {
      const isClose = last !== null && moment.at - last < this.#span * 0.2;
      if (!isClose) last = moment.at;
      if (isClose) layer.classList.add("two-high");
      const line = el("span", `moment ${isClose ? "high" : ""}`);
      line.style.left = this.#share(moment.at - this.#began);
      line.append(el("span", "flag", moment.text));
      layer.append(line);
    }
    return layer;
  }
}

/**
 * Draw the sums: where the run's time went.
 *
 * @param {Object} run The run.
 * @returns {HTMLElement} The line of figures.
 */
function sums({ figures, sums: given }) {
  const box = el("div", "sums");
  for (const { label, seconds, style } of given ?? usual(figures)) {
    const cell = el("div", `sum ${style}`);
    cell.append(el("b", "", short(seconds)), el("span", "", label));
    box.append(cell);
  }
  return box;
}

/**
 * Name the sums of a program's run.
 *
 * @param {Object} figures The seconds of work, of each kind of wait, and of the rest.
 * @returns {Object[]} The label, the seconds and the style of each.
 */
function usual(figures) {
  const troubled = figures.rest >= 1;
  const tries = figures.tries ? `, ${figures.tries} ${figures.tries === 1 ? "retry" : "retries"}` : "";
  const waited = figures.timer ? "Waiting" : "Waiting for a person";
  return [
    { label: "Total time", seconds: figures.total, style: "total" },
    { label: "Doing the work", seconds: figures.work, style: "work" },
    { label: waited, seconds: figures.person + figures.timer, style: "person" },
    troubled
      ? { label: `Recovering${tries}`, seconds: figures.rest, style: "rest" }
      : { label: "Temporal's own overhead", seconds: figures.rest, style: "own" },
  ];
}

/**
 * Say what the world outside knows about the run, such as the bank.
 *
 * @param {Object} run The run.
 * @returns {HTMLElement|null} The line, or null when there is nothing to say.
 */
function note({ note: said }) {
  if (!said) return null;
  const line = el("p", "note");
  line.append(el("b", "", `${said[0]}: `), said[1]);
  return line;
}

customElements.define("time-chart", TimeChart);
