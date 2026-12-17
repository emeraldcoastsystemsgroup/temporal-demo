/**
 * <status-bar>: the cluster, its namespace, the workers and the pretend carrier with its switch, in one line. With
 * `plain`, only the cluster and the namespace.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, onOverview } from "../lib/api.js";
import { button, el, render } from "../lib/dom.js";

/** The line in the page's header. */
class StatusBar extends HTMLElement {
  /** Follow the overview. */
  connectedCallback() {
    this.unsubscribe = onOverview((data) => this.#draw(data));
  }

  /** Stop following when the element leaves the page. */
  disconnectedCallback() {
    this.unsubscribe?.();
  }

  /**
   * Draw the line.
   *
   * @param {Object} data The overview.
   */
  #draw(data) {
    const cluster = item(
      data.health.ok ? "ok" : "bad",
      "Cluster",
      data.health.ok ? `up, server ${data.health.version}` : `not answering`,
    );
    const workers = data.workers.length;
    const namespace = item("", "Namespace", data.health.namespace);
    if (this.hasAttribute("plain")) {
      render(this, cluster, namespace);
      return;
    }
    const carrier = item(data.carrier_down ? "bad" : "ok", "Carrier API", data.carrier_down ? "down (503)" : "up");
    carrier.append(
      " ",
      button(data.carrier_down ? "Bring back" : "Take down", "small", () =>
        api("/api/carrier", { method: "POST", body: { down: !data.carrier_down } }),
      ),
    );
    render(this, cluster, namespace, item(workers ? "ok" : "bad", "Workers", String(workers)), carrier);
  }
}

/**
 * Make one entry: a coloured dot, a label and a value.
 *
 * @param {string} tone `ok`, `bad` or empty for grey.
 * @param {string} label What it is.
 * @param {string} value How it stands.
 * @returns {HTMLElement} The entry.
 */
function item(tone, label, value) {
  const span = el("span", "item");
  span.append(el("span", `dot ${tone}`), `${label}: `, el("b", "", value));
  return span;
}

customElements.define("status-bar", StatusBar);
