/**
 * <action-table>: the actions the model chose over many answers, how each ended, and what it does next in each
 * situation. One choice is chance; the counts show the pattern.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { el, render, short } from "../lib/dom.js";

const MOST_PATTERNS = 10;

/** Two tables: actions with their outcomes, and what follows what. */
class ActionTable extends HTMLElement {
  #last = "";

  /**
   * Show the counts.
   *
   * @param {Object} data The actions, the patterns and the names of the outcomes nobody wants.
   */
  show(data) {
    const text = JSON.stringify(data);
    if (text === this.#last) return;
    this.#last = text;
    if (!data.actions.length) {
      render(this, el("p", "muted small", "Nothing was answered yet."));
      return;
    }
    render(
      this,
      this.#actions(data.actions, data.unexpected),
      el("h3", "", "What comes next?"),
      this.#patterns(data.patterns.slice(0, MOST_PATTERNS)),
      el(
        "p",
        "small muted",
        "Steady: at least 80% with 95% confidence. Such a step could be plain code, without a model.",
      ),
    );
  }

  /**
   * Draw the actions and how they ended.
   *
   * @param {Object[]} actions The actions, the most frequent first.
   * @param {string[]} unexpected The outcomes to point out.
   * @returns {HTMLElement} The table.
   */
  #actions(actions, unexpected) {
    const table = tableWith("Action", "Chosen", "Outcomes", "On average");
    for (const { name, chosen, outcomes, seconds } of actions) {
      const row = el("tr");
      const ends = el("td");
      for (const [outcome, count] of outcomes)
        ends.append(el("span", `badge ${unexpected.includes(outcome) ? "failed" : ""}`, `${outcome} ${count}`));
      row.append(
        el("td", "", name),
        el("td", "figure", chosen),
        ends,
        el("td", "figure", seconds ? short(seconds) : ""),
      );
      table.append(row);
    }
    return table;
  }

  /**
   * Draw what the model does next in each situation.
   *
   * @param {Object[]} patterns The patterns, the surest first.
   * @returns {HTMLElement} The table.
   */
  #patterns(patterns) {
    const table = tableWith("After", "The model chose", "How often", "At least");
    for (const { after, then, times, total, at_least: least, steady } of patterns) {
      const row = el("tr");
      const sure = el("td", "figure", `${Math.round(least * 100)}% `);
      if (steady) sure.append(el("span", "badge done", "steady"));
      row.append(el("td", "", after), el("td", "", then), el("td", "figure", `${times} of ${total}`), sure);
      table.append(row);
    }
    return table;
  }
}

/**
 * Start a table.
 *
 * @param {...string} titles The columns.
 * @returns {HTMLElement} The table with its first row.
 */
function tableWith(...titles) {
  const table = el("table");
  const head = el("tr");
  for (const title of titles) head.append(el("th", "", title));
  table.append(head);
  return table;
}

customElements.define("action-table", ActionTable);
