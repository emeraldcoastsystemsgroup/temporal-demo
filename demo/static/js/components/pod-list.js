/**
 * <pod-list>: the pods in this computer's Kubernetes, by what they are, each with a Crash button, and how many general
 * workers to run. When Kubernetes is off it says how to start it.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, every } from "../lib/api.js";
import { button, el, render } from "../lib/dom.js";

/** The pods in three groups: workers, microservices, and the workflow and ticket tools. */
class PodList extends HTMLElement {
  /** Draw the controls and start asking for the pods. */
  connectedCallback() {
    this.tools = el("div", "row tools");
    this.tools.append(
      el("span", "small muted", "Run"),
      ...[1, 2, 4].map((count) =>
        button(String(count), "small", () => api("/api/systems/workers", { method: "POST", body: { count } })),
      ),
      el("span", "small muted", "general workers"),
    );
    this.list = el("ul", "workers");
    render(this, this.tools, this.list);
    this.stop = every(1500, () => this.refresh());
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /** Ask for the pods and draw them. */
  async refresh() {
    const { running, pods, reason } = await api("/api/systems");
    this.tools.classList.toggle("hidden", !running);
    if (!running) {
      render(this.list, el("li", "small", reason));
      return;
    }
    const groups = [
      ["Workers", "worker"],
      ["Microservices", "service"],
      ["Workflow and ticket tools", "tool"],
    ];
    render(
      this.list,
      ...groups.flatMap(([title, kind]) => [
        el("li", "label", title),
        ...pods.filter((pod) => pod.kind === kind).map((pod) => this.#pod(pod)),
        kind === "tool" &&
          el(
            "li",
            "small muted",
            "The n8n and Tickets tabs open them. Sign in with demo@example.com (n8n) or demo, password temporal-demo.",
          ),
      ]),
    );
  }

  /**
   * Draw one pod with its Crash button.
   *
   * @param {Object} pod The pod.
   * @returns {HTMLElement} The list item.
   */
  #pod(pod) {
    const item = el("li");
    const info = el("div");
    const restarts = pod.restarts ? ` · started again ${pod.restarts}×` : "";
    info.append(
      el("span", `dot ${pod.ready ? "ok" : "bad"}`),
      el("span", "name", pod.app),
      el("div", "small muted", `${pod.name.slice(-5)} · ${pod.state} · up ${pod.uptime}s${restarts}`),
    );
    const crash = button("Crash", "small danger", () => api(`/api/systems/pods/${pod.name}/crash`, { method: "POST" }));
    crash.title = "kill -9 in the pod; Kubernetes starts it again";
    item.append(info, crash);
    return item;
  }
}

customElements.define("pod-list", PodList);
