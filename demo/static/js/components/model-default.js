/**
 * <model-default>: which model new conversations use and why, and the monthly check that keeps the choice up to date.
 *
 * Set `state` to what the server says. Fires "changed" after a button changed something.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api } from "../lib/api.js";
import { button, choice, day, el, render } from "../lib/dom.js";
import { modelOptions } from "../lib/models.js";

/** The default model, the last check and the next one. */
class ModelDefault extends HTMLElement {
  #last = "";

  /**
   * Show how things stand.
   *
   * @param {Object} state The models, the default one, the schedule and the last check.
   */
  set state(state) {
    const text = JSON.stringify(state);
    if (text === this.#last) return;
    this.#last = text;
    const { models, checked, default: current, schedule, last } = state;
    const names = Object.fromEntries(models.map((model) => [model.id, model.name]));
    const buttons = el("div", "row");
    const check = button(last?.running ? "Checking" : "Check the models now", "small primary", () => this.#do("check"));
    check.disabled = Boolean(last?.running);
    check.title = `Gives the newest recorded turns, 3 times each, to ${checked.map((id) => names[id]).join(", ")}`;
    buttons.append(
      check,
      button(schedule.on ? "Switch the monthly check off" : "Check on the 1st of every month", "small", () =>
        this.#do("schedule", { on: !schedule.on }),
      ),
    );
    render(
      this,
      choice(modelOptions(models), current.model, "The model of new conversations", (model) =>
        this.#do("default", { model }),
      ),
      el("p", "small muted", `For new conversations. ${current.why}`),
      buttons,
      this.#checks(schedule, last, names),
    );
  }

  /**
   * Describe the last check and the next one.
   *
   * @param {{on: boolean, next: ?string}} schedule The monthly check.
   * @param {?Object} last The newest check.
   * @param {Object<string, string>} names What people call each model.
   * @returns {HTMLElement} The lines.
   */
  #checks(schedule, last, names) {
    const box = el("div", "last small");
    box.append(
      el("p", "", schedule.on && schedule.next ? `Next check: ${day(schedule.next)}.` : "The monthly check is off."),
    );
    if (!last) return box;
    const link = el("a", "", "Open it in Temporal's Web UI ↗");
    Object.assign(link, { href: last.url, target: "_blank", rel: "noopener" });
    const result = last.running
      ? "The models are being compared now."
      : `Last check, ${day(last.at)}, on ${last.turns ?? 0} turns: ` +
        (last.changed ? `${names[last.model] ?? last.model} became the default.` : "no change.");
    box.append(el("p", "", result), ...(last.why ?? []).map((why) => el("p", "muted", why)), link);
    return box;
  }

  /**
   * Ask the server for a change.
   *
   * @param {string} what The address's last part: `check`, `schedule` or `default`.
   * @param {Object} body The details.
   */
  async #do(what, body = {}) {
    await api(`/api/performance/models/${what}`, { method: "POST", body });
    this.dispatchEvent(new CustomEvent("changed", { bubbles: true }));
  }
}

customElements.define("model-default", ModelDefault);
