/**
 * <ticket-list>: the latest tickets of the attached ticket system. Choosing one fires "open-process" with its workflow;
 * its number opens the ticket itself.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, every } from "../lib/api.js";
import { button, el, render } from "../lib/dom.js";

/** The latest tickets. */
class TicketList extends HTMLElement {
  /** Attach the ticket system, then keep asking for its tickets. */
  async connectedCallback() {
    this.list = el("ul", "workers");
    render(
      this,
      el(
        "p",
        "small muted",
        "A real Gitea, in Kubernetes. Any ticket you open there starts a workflow. Sign in as demo (on call) or sam " +
          "(a customer), password temporal-demo.",
      ),
      this.list,
    );
    try {
      await api("/api/products/gitea/ready", { method: "POST", body: {} });
    } catch (error) {
      render(this.list, el("li", "small", error.message));
      return;
    }
    this.stop = every(2500, () => this.#refresh());
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /** Ask for the tickets and draw them. */
  async #refresh() {
    let tickets;
    try {
      tickets = await api("/api/products/gitea/tickets");
    } catch (error) {
      render(this.list, el("li", "small", error.message));
      return;
    }
    const text = JSON.stringify(tickets);
    if (text === this.shown) return; // a button is not replaced under the pointer
    this.shown = text;
    const none = el("li", "small muted", "No ticket yet.");
    render(this.list, ...(tickets.length ? tickets.map((ticket) => this.#ticket(ticket)) : [none]));
  }

  /**
   * Draw one ticket.
   *
   * @param {Object} ticket The ticket.
   * @returns {HTMLElement} The list item.
   */
  #ticket(ticket) {
    const item = el("li");
    const info = el("div");
    const link = el("a", "name", `#${ticket.number} ${ticket.title} ↗`);
    Object.assign(link, { href: ticket.url, target: "_blank", rel: "noopener" });
    const state = [ticket.state, ...ticket.labels].join(" · ");
    info.append(link, el("div", "small muted", `${state} · workflow: ${ticket.status}`));
    item.append(info);
    if (ticket.workflow) {
      item.append(
        button("Watch", "small", () => {
          this.dispatchEvent(new CustomEvent("open-process", { detail: ticket.workflow, bubbles: true }));
        }),
      );
    }
    return item;
  }
}

customElements.define("ticket-list", TicketList);
