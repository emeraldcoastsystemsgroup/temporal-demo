/**
 * <question-list>: one page's demonstrations, grouped, each a question with the buttons that answer it.
 * page="business" lists that page's; without it, the first page's.
 * Pressing a button starts its run and fires "run" with the new run's id; a button that has an address opens it.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, page } from "../lib/api.js";
import { button, el, render } from "../lib/dom.js";

/** The numbered questions on the left of a page. */
class QuestionList extends HTMLElement {
  /** Load the page's demonstrations and draw them. */
  async connectedCallback() {
    const scenarios = await api(`/api/scenarios?page=${this.getAttribute("page") || ""}`);
    const list = el("ol");
    let group = "";
    scenarios.forEach((scenario, index) => {
      if (scenario.group !== group) list.append(el("li", "group label", scenario.group));
      group = scenario.group;
      list.append(this.#question(scenario, index + 1));
    });
    render(this, list);
  }

  /**
   * Draw one question with its buttons.
   *
   * @param {Object} scenario The demonstration.
   * @param {number} number Its place in the list, from 1.
   * @returns {HTMLElement} The list item.
   */
  #question(scenario, number) {
    const item = el("li");
    item.dataset.key = scenario.key;
    const title = el("div", "q");
    title.append(el("span", "n", `${number}.`), el("span", "", scenario.question));
    const choices = scenario.buttons.map((choice, index) =>
      button(choice.label, index === 0 ? "primary small" : "small", () =>
        choice.href ? location.assign(page(choice.href)) : this.#run(scenario, choice),
      ),
    );
    const row = el("div", "row");
    row.append(...choices);
    item.append(title, row);
    return item;
  }

  /**
   * Start a demonstration and mark its question.
   *
   * @param {Object} scenario The demonstration.
   * @param {Object} choice The button that was pressed.
   */
  async #run(scenario, choice) {
    const run = await api(`/api/scenarios/${scenario.key}`, { method: "POST", body: choice.params });
    this.querySelectorAll("li").forEach((item) => item.classList.toggle("active", item.dataset.key === scenario.key));
    this.dispatchEvent(new CustomEvent("run", { detail: run.id, bubbles: true }));
  }
}

customElements.define("question-list", QuestionList);
