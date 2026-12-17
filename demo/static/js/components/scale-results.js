/** <scale-results>: the load-test runs so far, as bars of orders per second.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { onOverview } from "../lib/api.js";
import { el, render } from "../lib/dom.js";

/** One bar for each of the newest load tests. */
class ScaleResults extends HTMLElement {
  /** Follow the overview. */
  connectedCallback() {
    this.unsubscribe = onOverview((data) => this.#draw(data.scale_results));
  }

  /** Stop following when the element leaves the page. */
  disconnectedCallback() {
    this.unsubscribe?.();
  }

  /**
   * Draw the bars. The fastest run fills the width.
   *
   * @param {Object[]} results The load tests, oldest first.
   */
  #draw(results) {
    if (!results.length) {
      render(this, el("p", "small muted", "Run question 6 with 1 worker, then with 4."));
      return;
    }
    const best = Math.max(...results.map((result) => result.orders_per_second));
    render(
      this,
      ...results.slice(-6).map((result) => {
        const row = el("div", "bar");
        const track = el("div", "track");
        const fill = el("div", "fill");
        fill.style.width = `${Math.max(3, (100 * result.orders_per_second) / best)}%`;
        track.append(fill);
        row.append(
          el("span", "", `${result.workers} worker${result.workers > 1 ? "s" : ""}`),
          track,
          el("span", "small", `${result.seconds} s, ${result.orders_per_second}/s`),
        );
        return row;
      }),
    );
  }
}

customElements.define("scale-results", ScaleResults);
