/**
 * <model-compare>: give a post's recorded inputs to another model, and show for each turn whether it took the same
 * step. The model that took the steps gets every input again too, so the two are measured alike and you see how often it
 * repeats itself.
 *
 * Set `models` to the list of models, then call `show(post, comparison)`. Fires "compare" with { model, times } when
 * the button is pressed, "use-model" with a model's id, and "models-changed" when a provider was set up.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "./provider-settings.js";
import { brief, button, choice, el, render } from "../lib/dom.js";
import { modelOptions } from "../lib/models.js";

/** How often each input is given, and what the list calls it. */
const TIMES = { 1: "once", 5: "5 times each", 20: "20 times each" };

/** Write what one turn costs. Nothing is known about the price of some models. */
const cost = (dollars) => (dollars === null || dollars === undefined ? "?" : dollars ? `$${dollars.toFixed(5)}` : "$0");

/** The controls, the decision, the sums and every turn. */
class ModelCompare extends HTMLElement {
  #names = {};
  #default = "";
  #last = "";
  #model = "";
  #times = "5";

  /** Build the controls once, so that a redraw does not close an open list. */
  connectedCallback() {
    this.controls = el("div", "row");
    this.result = el("div");
    this.settings = el("provider-settings");
    this.settings.addEventListener("changed", ({ detail: { model } }) => {
      this.#model = model ?? this.#model;
      this.dispatchEvent(new CustomEvent("models-changed", { bubbles: true }));
    });
    render(this, this.controls, this.result, this.settings);
  }

  /**
   * Take the models to choose from.
   *
   * @param {{models: Object[], default: Object}} known The models, and which one is the default.
   */
  set models({ models, default: current }) {
    this.#default = current.model;
    const names = Object.fromEntries(models.map((model) => [model.id, model.name]));
    if (JSON.stringify(names) === JSON.stringify(this.#names)) return;
    this.#names = names;
    if (!names[this.#model]) this.#model = models.find((model) => model.id !== current.model)?.id ?? current.model;
    this.start = button("Run the inputs again", "primary", () =>
      this.dispatchEvent(
        new CustomEvent("compare", { detail: { model: this.#model, times: Number(this.#times) }, bubbles: true }),
      ),
    );
    render(
      this.controls,
      el("span", "", "Try"),
      choice(modelOptions(models), this.#model, "The model to try", (model) => (this.#model = model)),
      choice(TIMES, this.#times, "How often each input is given", (times) => (this.#times = times)),
      this.start,
      button("Other providers…", "small", () => this.settings.open()),
    );
  }

  /**
   * Show a post's newest comparison.
   *
   * @param {number} turns How many turns the post has that can be run again.
   * @param {?Object} comparison The comparison, or null when there is none.
   */
  show(turns, comparison) {
    if (this.start) this.start.disabled = !turns || Boolean(comparison?.running);
    const text = JSON.stringify([turns, comparison, this.#names]);
    if (text === this.#last) return;
    this.#last = text;
    if (!comparison) {
      const says = turns
        ? `This answer took ${turns} ${turns === 1 ? "turn" : "turns"}. Temporal has the exact input of each.`
        : "Nothing is recorded for this answer yet.";
      render(this.result, el("p", "muted small", says));
      return;
    }
    render(this.result, ...this.#drawResult(comparison));
  }

  /**
   * Draw a comparison, also while it goes on.
   *
   * @param {Object} comparison The report so far.
   * @returns {HTMLElement[]} Its parts.
   */
  #drawResult(comparison) {
    const { running, error, done, total, why, replace, other, url } = comparison;
    const link = el("a", "small", "Open the comparison in Temporal's Web UI ↗");
    Object.assign(link, { href: url, target: "_blank", rel: "noopener" });
    if (error) return [el("p", "note", `The comparison failed: ${error}`), link];
    const decision = el("div", `decision ${replace ? "replace" : ""}`);
    decision.append(el("div", "", why || "Waking up the models."));
    if (running) decision.append(el("div", "small muted", `${done} of ${total || "?"} tries done`));
    if (replace && !running && other !== this.#default)
      decision.append(
        button(`Use ${this.#name(other)} from now on`, "small primary", () =>
          this.dispatchEvent(new CustomEvent("use-model", { detail: other, bubbles: true })),
        ),
      );
    return [decision, this.#sums(comparison.summaries), ...comparison.turns.map((turn) => this.#turn(turn)), link];
  }

  /**
   * Draw the sums of both models as a table.
   *
   * @param {Object[]} summaries One entry for each model.
   * @returns {HTMLElement} The table.
   */
  #sums(summaries) {
    const table = el("table");
    const head = el("tr");
    for (const title of [
      "Model",
      "Same step",
      "At least",
      "First word",
      "Whole turn",
      "Tokens a second",
      "Cost a turn",
    ])
      head.append(el("th", "", title));
    head.children[2].title = "The smallest share these counts allow, with 95% confidence";
    table.append(head);
    for (const sum of summaries) {
      const row = el("tr");
      row.append(
        el("td", "", this.#name(sum.model)),
        el("td", "figure", `${sum.same} of ${sum.tries}`),
        el("td", "figure", `${Math.round(sum.at_least * 100)}%`),
        el("td", "figure", `${sum.first.toFixed(2)} s`),
        el("td", "figure", `${sum.seconds.toFixed(2)} s`),
        el("td", "figure", sum.tokens_per_second ? Math.round(sum.tokens_per_second) : ""),
        el("td", "figure", cost(sum.cost)),
      );
      table.append(row);
    }
    return table;
  }

  /**
   * Draw one turn: what was done then, and what each model did with the same input.
   *
   * @param {{turn: Object, tries: Object[]}} entry The recorded turn and the tries.
   * @returns {HTMLElement} The turn.
   */
  #turn({ turn, tries }) {
    const box = el("div", "step");
    const then = el("p");
    then.append(el("b", "", `Turn ${turn.ref.turn}: ${turn.action} `), el("code", "", brief(turn.shown, 140)));
    box.append(then);
    for (const model of new Set(tries.map((one) => one.model)))
      box.append(
        this.#contestant(
          model,
          tries.filter((one) => one.model === model),
        ),
      );
    return box;
  }

  /**
   * Draw one model's tries at a turn.
   *
   * @param {string} model The model's id.
   * @param {Object[]} tries Its tries.
   * @returns {HTMLElement} One line: a mark for each try, the middle time, and what differed.
   */
  #contestant(model, tries) {
    const row = el("div", "contestant small");
    const marks = el("span", "marks");
    for (const one of tries) {
      const mark = el("i", one.same);
      mark.title = `${one.action || "no answer"}: ${one.why}`;
      marks.append(mark);
    }
    const times = tries.map((one) => one.seconds).sort((left, right) => left - right);
    const differs = el("div");
    const reasons = new Map();
    for (const one of tries.filter(({ same }) => same === "no")) reasons.set(one.why, (reasons.get(one.why) ?? 0) + 1);
    for (const [why, count] of reasons) differs.append(el("p", "differs", count > 1 ? `${why} (${count} times)` : why));
    if (!reasons.size) differs.append(el("p", "differs", "the same step"));
    row.append(
      el("span", "", this.#name(model)),
      marks,
      el("span", "", `${times[Math.floor(times.length / 2)].toFixed(2)} s`),
      differs,
    );
    return row;
  }

  /** What people call a model. */
  #name(model) {
    return this.#names[model] ?? model;
  }
}

customElements.define("model-compare", ModelCompare);
