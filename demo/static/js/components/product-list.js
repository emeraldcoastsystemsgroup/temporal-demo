/**
 * <product-list>: the products that can be attached. Choosing one reads its own description of its API and lists what
 * it can do, each with what happens when an answer is lost.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api } from "../lib/api.js";
import { button, el, render } from "../lib/dom.js";

/** The products, and the operations of the chosen one. */
class ProductList extends HTMLElement {
  /** List the products. */
  async connectedCallback() {
    this.rows = el("div", "row");
    this.search = el("input");
    Object.assign(this.search, { type: "search", placeholder: "Find an operation", className: "hidden" });
    this.search.setAttribute("aria-label", "Find an operation");
    this.search.addEventListener("input", () => this.#read());
    this.found = el("div", "operations");
    render(this, this.rows, this.search, this.found);
    const products = await api("/api/products");
    render(
      this.rows,
      ...products.map((product) => {
        const choose = button(product.name, "small", () => this.#choose(product));
        choose.title = product.about;
        choose.dataset.id = product.id;
        return choose;
      }),
    );
    await this.#choose(products[0]);
  }

  /**
   * Show another product.
   *
   * @param {Object} product The product.
   */
  async #choose(product) {
    this.product = product;
    this.search.value = "";
    this.rows.querySelectorAll("button").forEach((node) => {
      node.classList.toggle("current", node.dataset.id === product.id);
    });
    render(this.found, el("p", "small muted", `Reading ${product.name}'s description…`));
    await this.#read();
  }

  /** Read what the product can do, as far as it fits the words in the box. */
  async #read() {
    const { product } = this;
    const words = this.search.value;
    let answer;
    try {
      answer = await api(`/api/products/${product.id}?find=${encodeURIComponent(words)}`);
    } catch (error) {
      render(this.found, el("p", "small muted", error.message));
      return;
    }
    if (product !== this.product || words !== this.search.value) return; // somebody chose something else meanwhile
    this.search.classList.remove("hidden");
    const state = product.connected ? `connected at ${product.address}` : "not connected: its description only";
    const count = words ? `${answer.fits} of ${answer.total}` : answer.total;
    render(
      this.found,
      el("p", "small muted", `${product.about}. ${count} operations, ${state}.`),
      ...answer.operations.map((operation) => this.#operation(operation)),
    );
  }

  /**
   * Draw one operation.
   *
   * @param {Object} operation The operation.
   * @returns {HTMLElement} Its row.
   */
  #operation(operation) {
    const row = el("div", "operation");
    const name = el("div");
    name.append(el("code", "", `${this.product.id}.${operation.name}`));
    name.append(el("span", "small muted", operation.repeatable ? "sent again" : "looks first"));
    row.append(name, el("div", "small muted", `${operation.method} ${operation.path}`));
    if (operation.about) row.title = operation.about;
    return row;
  }
}

customElements.define("product-list", ProductList);
