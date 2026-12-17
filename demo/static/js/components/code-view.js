/**
 * <code-view>: a workflow's source file, with the line that a run stands on lit up and a remark on every line that
 * ran a step: how long it took, in the margin. The time is amber when the step needed more than one try.
 *
 * Set `code` when the file changed and `run` whenever there is news of the run.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { el, render } from "../lib/dom.js";

/** The sign in front of a line, for each state of its step. */
const SIGN = { done: "✓", timed_out: "✓", failed: "✕" };

/** The listing. */
class CodeView extends HTMLElement {
  #lines = new Map();
  #at = 0;
  #code = null;

  /**
   * Show a version of the file.
   *
   * @param {Object} code The file, as the server describes it.
   */
  set code(code) {
    const before = new Set(this.#code?.lines.map(textOf));
    this.#lines.clear();
    const list = el("div", "listing");
    const folded = new Map(code.folds.map(([first, last]) => [first, last]));
    let hiddenTo = 0;
    for (let number = code.first; number <= code.lines.length; number += 1) {
      if (number <= hiddenTo) continue;
      const line = this.#line(number, code.lines[number - 1]);
      if (folded.has(number)) {
        hiddenTo = folded.get(number);
        line.code.append(el("span", "fold", " …"));
      }
      if (this.#code && !before.has(textOf(code.lines[number - 1]))) line.row.classList.add("new");
      if (code.problem?.line === number) {
        line.row.classList.add("wrong");
        line.code.append(el("span", "problem", `  ← ${code.problem.text}`));
      }
      this.#lines.set(number, line);
      list.append(line.row);
    }
    this.#code = code;
    render(this, list);
  }

  /**
   * Show where a run is.
   *
   * @param {Object|null} run The run, or null when there is none.
   */
  set run(run) {
    const top = Math.round(this.getBoundingClientRect().top + window.scrollY) + 14;
    this.style.setProperty("--listing-top", `${top}px`); // what is above the listing changes its height
    const [first, last] = run?.line ?? [0, 0];
    const steps = new Map();
    for (const row of run?.rows ?? []) if (row.lines) steps.set(row.lines[0], row);
    if (first && first !== this.#at) this.#follow(first, last);
    this.#at = first;
    for (const [number, line] of this.#lines) {
      const row = steps.get(number);
      const here = number >= first && number <= last;
      line.row.classList.toggle("here", here);
      line.row.dataset.state = here ? run.state : row ? "ran" : "";
      line.sign.textContent = here ? "▶" : row ? (SIGN[row.state] ?? "") : "";
      line.took.textContent = row ? took(row) : "";
      line.took.classList.toggle("again", row?.tries > 1);
    }
  }

  /**
   * Scroll the listing, and only the listing, until these lines can be seen with a little of what is around them.
   *
   * @param {number} first The first line.
   * @param {number} last The last line.
   */
  #follow(first, last) {
    const [top, bottom] = [this.#lines.get(first)?.row, (this.#lines.get(last) ?? this.#lines.get(first))?.row];
    if (!top) return;
    const box = this.getBoundingClientRect();
    const around = 4 * top.offsetHeight;
    const above = top.getBoundingClientRect().top - around - box.top;
    const below = bottom.getBoundingClientRect().bottom + around - box.bottom;
    if (above < 0) this.scrollBy({ top: above, behavior: "smooth" });
    else if (below > 0) this.scrollBy({ top: below, behavior: "smooth" });
  }

  /**
   * Draw one line of the program.
   *
   * @param {number} number The line's number.
   * @param {string[][]} pieces Its words, each with the kind of word it is.
   * @returns {Object} The row and the parts of it that change.
   */
  #line(number, pieces) {
    const row = el("div", "code-line");
    const sign = el("span", "sign");
    const code = el("span", "source");
    for (const [kind, text] of pieces) code.append(el("span", kind && `code-${kind}`, text));
    const time = el("span", "took");
    row.append(sign, time, el("span", "number", number), code);
    return { row, sign, code, took: time };
  }
}

/** Put the pieces of a line together again. */
const textOf = (pieces) => pieces.map(([, text]) => text).join("");

/**
 * Say how long a step took, or has taken so far.
 *
 * @param {Object} row The step's row of the chart.
 * @returns {string} Such as "4.0 s".
 */
function took(row) {
  const began = row.segments[0].began;
  const ended = row.segments.at(-1).ended ?? Date.now() / 1000;
  return `${Math.max(0, ended - began).toFixed(1)} s`;
}

customElements.define("code-view", CodeView);
