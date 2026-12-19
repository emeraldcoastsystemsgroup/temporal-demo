/**
 * <worker-panel>: the worker processes on this computer and the controls over them, what the service sees
 * polling each task queue, and the console output of the workers the dashboard started.
 *
 * With kinds="agent,orders" it shows only those kinds, and the task queues of the same names unless queues="..." names
 * others, and leaves out the controls for scaling order workers. without="..." leaves out kinds and queues by name.
 *
 * A kind of worker and a task queue are named there as Python names them. Each process is shown with the language it
 * is written in, and each task queue under its real name, which has the ending of the chosen language: orders-java.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, every, onOverview } from "../lib/api.js";
import { button, el, render } from "../lib/dom.js";

/** What each kind of worker is called on the page. */
const KINDS = {
  orders: "Orders",
  purchases: "Purchases",
  pipeline: "Five steps",
  agent: "Agent",
  "agent-privileged": "Agent, privileged",
  payroll: "Payroll",
  "invoices-v1": "Invoices, version 1",
  "invoices-v2": "Invoices, version 2",
  reports: "Reports",
  batch: "Statements",
  finance: "Finance worker",
  ledger: "Finance system",
  script: "Script worker",
  training: "Training: the workflow",
  "training-gpu": "Training: the graphics card",
};

/** Whether a panel with these limits shows something of this name. */
const shown = (name, only, without) => (!only || only.includes(name)) && !without.includes(name);

/** The worker processes, the pollers Temporal sees, and the console. */
class WorkerPanel extends HTMLElement {
  /** Build the panel and start following the workers. */
  connectedCallback() {
    this.since = 0;
    this.kinds = this.getAttribute("kinds")?.split(",");
    this.queues = this.getAttribute("queues")?.split(",") || this.kinds;
    this.without = this.getAttribute("without")?.split(",") || [];
    this.list = el("ul", "workers");
    this.pollers = el("div", "pollers");
    this.console = el("pre");
    const tools = el("div", "row");
    tools.append(
      button("Add order worker", "small", () => api("/api/workers", { method: "POST", body: { kind: "orders" } })),
      el("span", "small muted", "Run"),
      ...[1, 2, 4].map((count) =>
        button(String(count), "small", () => api("/api/workers/scale", { method: "POST", body: { count } })),
      ),
      el("span", "small muted", "order workers"),
    );
    render(
      this,
      this.kinds ? null : tools,
      el("div", "label", "Processes on this computer"),
      this.list,
      el("div", "label", "Seen polling by Temporal"),
      this.pollers,
      el("div", "label", "Console"),
      this.console,
    );
    this.list.style.marginTop = "10px";
    tools.style.marginBottom = "14px";
    this.unsubscribe = onOverview((data) => this.#draw(data));
    this.stopConsole = every(1000, () => this.#drawConsole());
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.unsubscribe?.();
    this.stopConsole?.();
  }

  /**
   * Draw the processes and the pollers.
   *
   * @param {Object} data The overview.
   */
  #draw(data) {
    const workers = data.workers.filter((worker) => shown(worker.kind, this.kinds, this.without));
    render(
      this.list,
      ...(workers.length
        ? workers.map((worker) => this.#worker(worker))
        : [el("li", "muted small", "None. Work waits in the queue until a worker starts.")]),
    );
    const lines = this.#pollers(data.queues);
    render(this.pollers, ...(lines.length ? lines : [el("div", "", "no workers polling")]));
  }

  /**
   * Describe who asks for work on the queues this panel shows.
   *
   * @param {Object[]} queues The task queues: each with its real `name`, and as `base` the name Python gives it.
   * @returns {HTMLElement[]} One line for each poller and each backlog.
   */
  #pollers(queues) {
    const lines = [];
    const mine = queues.filter((queue) => shown(queue.base ?? queue.name, this.queues, this.without));
    const width = Math.max(11, ...mine.map((queue) => queue.name.length));
    for (const queue of mine) {
      for (const { identity, seconds_ago: seconds } of queue.pollers) {
        lines.push(
          el("div", seconds > 70 ? "old" : "", `${queue.name.padEnd(width)} ${identity.padEnd(22)} ${seconds}s ago`),
        );
      }
      if (queue.backlog) lines.push(el("div", "", `${queue.name.padEnd(width)} backlog ${queue.backlog}`));
    }
    return lines;
  }

  /**
   * Draw one process with its buttons.
   *
   * @param {Object} worker The process.
   * @returns {HTMLElement} The list item.
   */
  #worker(worker) {
    const item = el("li");
    const info = el("div");
    // A server that does not say the language yet gets the line it always had.
    const written = worker.language_title ? ` · ${worker.language_title}` : "";
    info.append(
      el("span", "name", worker.name),
      el(
        "span",
        "small muted",
        `  ${KINDS[worker.kind] || worker.kind}${written} · process ${worker.pid} · ` +
          `${worker.managed ? "started here" : "started in a terminal"} · up ${worker.uptime}s`,
      ),
    );
    const actions = el("div", "row");
    actions.append(
      button("Crash", "small danger", () => api(`/api/workers/${worker.pid}/crash`, { method: "POST" })),
      button("Stop", "small", () => api(`/api/workers/${worker.pid}/stop`, { method: "POST" })),
    );
    actions.firstChild.title = "kill -9: no cleanup, no goodbye";
    actions.lastChild.title = "SIGTERM: finish running steps, take no new ones";
    item.append(info, actions);
    return item;
  }

  /** Add the console lines that are new. */
  async #drawConsole() {
    const lines = await api(`/api/console?since=${this.since}`);
    if (!lines.length) return;
    const atEnd = this.console.scrollTop + this.console.clientHeight >= this.console.scrollHeight - 16;
    this.since = lines.at(-1).t;
    for (const line of lines.filter((line) => shown(line.kind, this.kinds, this.without))) {
      const row = el("div");
      const text = String(line.text);
      row.append(
        el("span", "who", `${line.worker}  `),
        el("span", /CRASHED|killed|503|Error/.test(text) ? "bad" : "", text),
      );
      this.console.append(row);
    }
    while (this.console.childElementCount > 400) this.console.firstChild.remove();
    if (atEnd) this.console.scrollTop = this.console.scrollHeight;
  }
}

customElements.define("worker-panel", WorkerPanel);
