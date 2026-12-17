/**
 * <process-view workflow-id="...">: the reusable watch screen for any workflow.
 *
 * It draws the timeline the server folds out of the workflow's event history (steps, loops, branches, waits,
 * decisions, child processes, the outcome), and puts decision buttons on any workflow waiting for a person. It knows
 * nothing about orders or agents: point it at any workflow id. It polls once a second.
 *
 * Fires "process-change" with the new view when something changed, and "open-process" with the id of a child process
 * when its link is pressed. An encrypted process offers to be read with the key.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { api, every } from "../lib/api.js";
import { brief, button, duration, el, isoClock, money, render } from "../lib/dom.js";

/** The word in front of each kind of entry. */
const KIND = {
  start: "START",
  step: "STEP",
  loop: "LOOP",
  branch: "BRANCH",
  wait: "WAIT",
  decision: "PERSON",
  input: "INPUT",
  turn: "TURN",
  post: "POST",
  child: "CHILD",
  end: "END",
};
/** How each state is written. */
const STATE = {
  done: "done",
  running: "running",
  retrying: "retrying",
  waiting: "waiting",
  failed: "failed",
  canceled: "canceled",
  timed_out: "timed out",
};

/** The picture of one workflow. */
class ProcessView extends HTMLElement {
  static observedAttributes = ["workflow-id"];

  /** Show the workflow that the attribute names. */
  connectedCallback() {
    this.#restart();
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /** Show another workflow when the attribute changes. */
  attributeChangedCallback() {
    if (this.isConnected) this.#restart();
  }

  /**
   * Show another workflow.
   *
   * @param {string} id The workflow's id.
   */
  set workflowId(id) {
    this.setAttribute("workflow-id", id);
  }

  /** The id of the workflow that is shown. */
  get workflowId() {
    return this.getAttribute("workflow-id");
  }

  /** Forget the last workflow and start asking for the new one. */
  #restart() {
    this.stop?.();
    this.last = "";
    this.withKey = false;
    if (!this.workflowId) {
      render(
        this,
        el(
          "p",
          "empty",
          this.getAttribute("empty") || "Run a demonstration, or pick a process from the list, to watch it here.",
        ),
      );
      return;
    }
    render(this, el("p", "empty", "Loading…"));
    this.stop = every(1000, () => this.refresh());
  }

  /** Ask for the workflow, and redraw if anything changed. */
  async refresh() {
    const id = this.workflowId;
    const view = await api(`/api/workflows/${encodeURIComponent(id)}${this.withKey ? "?key=1" : ""}`);
    if (id !== this.workflowId) return; // another process was chosen while this one was loading
    const text = JSON.stringify(view);
    if (text === this.last) return;
    this.last = text;
    this.#draw(view);
    this.dispatchEvent(new CustomEvent("process-change", { detail: view, bubbles: true }));
  }

  /**
   * Draw the line of facts above the timeline.
   *
   * @param {Object} view The workflow, as the server describes it.
   * @returns {HTMLElement} The facts.
   */
  #facts(view) {
    const facts = el("div", "meta");
    const link = el("a", "mono", view.id);
    link.href = view.url;
    link.target = "_blank";
    link.rel = "noopener";
    link.title = "Open in the Temporal Web UI";
    const status = el("span", `badge ${view.status}`, view.status);
    facts.append(
      cell("Process", link),
      cell("Type", el("span", "", view.type)),
      cell("Status", status),
      view.status === "running"
        ? cell("Now", el("span", "", view.stage || "…"))
        : cell("Result", el("span", "", gist(view.result, 110))),
      view.build ? cell("Code version", el("span", "", view.build)) : "",
    );
    return facts;
  }

  /**
   * Draw the whole picture.
   *
   * @param {Object} view The workflow, as the server describes it.
   */
  #draw(view) {
    const list = el("ol", "timeline");
    list.append(...view.nodes.map((node) => this.#node(node, view.id)));
    const ledger = view.ledger
      ? el(
          "p",
          "small muted",
          `Bank ledger: charged ${money(view.ledger.charged ?? 0)}` +
            (view.ledger.refunded ? `, refunded ${money(view.ledger.refunded)}` : "") +
            `, keyed by ${view.id}.`,
        )
      : null;
    render(
      this,
      this.#facts(view),
      view.encrypted ? this.#keyhole() : null,
      list,
      ledger,
      history(view.events, view.event_count),
    );
  }

  /**
   * Show whether an encrypted process is being read with the key, and the button that changes that.
   *
   * @returns {HTMLElement} The line and its button.
   */
  #keyhole() {
    const box = el("div", "keyhole row");
    box.append(
      el(
        "span",
        "small",
        this.withKey
          ? "Decrypted with the key. Temporal does not have it."
          : "Encrypted. This is what Temporal stores.",
      ),
      button(this.withKey ? "Show what Temporal stores" : "Show with the key", "small", () => {
        this.withKey = !this.withKey;
        return this.refresh();
      }),
    );
    return box;
  }

  /**
   * Draw one entry of the timeline.
   *
   * @param {Object} node The step, wait, decision or child process.
   * @param {string} workflowId The workflow it belongs to.
   * @returns {HTMLElement} The list item.
   */
  #node(node, workflowId) {
    const item = el("li", `node ${node.kind} ${node.state}`);
    const label = node.label.replace(/^(Loop|Branch):\s*/, "");
    const text = el("div", "text");
    if (node.link)
      text.append(
        button(`${label}: ${node.link}`, "link what", () =>
          this.dispatchEvent(new CustomEvent("open-process", { detail: node.link, bubbles: true })),
        ),
      );
    else text.append(el("div", "what", label));
    const facts = [STATE[node.state] || node.state];
    if (node.attempt > 1) facts.push(`attempt ${node.attempt}`);
    if (node.worker) facts.push(`on ${node.worker}`);
    const took = duration(node.started, node.ended);
    if (took) facts.push(took);
    if (node.detail && node.kind !== "end") facts.push(node.detail);
    text.append(el("div", "sub", facts.join(" · ")));
    const data = node.kind === "start" ? "" : gist(node.data);
    if (data) text.append(el("div", "data", data));
    if (node.options?.length) text.append(this.#decide(node, workflowId));
    item.append(
      el("span", "kind", KIND[node.kind] || node.kind.toUpperCase()),
      el("span", "mark"),
      text,
      el("span", "small muted", isoClock(node.started)),
    );
    return item;
  }

  /**
   * Draw the buttons for an open decision.
   *
   * @param {Object} node The decision, with its options.
   * @param {string} workflowId The workflow that waits for it.
   * @returns {HTMLElement} The box with the buttons.
   */
  #decide(node, workflowId) {
    const box = el("div", "decide");
    box.append(el("p", "", "Waiting for a decision"));
    const row = el("div", "row");
    node.options.forEach((option, index) => {
      const style = /reject|decline|cancel/i.test(option) ? "danger" : index === 0 ? "primary" : "";
      row.append(
        button(option[0].toUpperCase() + option.slice(1), style, async () => {
          await api(`/api/workflows/${encodeURIComponent(workflowId)}/decide`, {
            method: "POST",
            body: { choice: option },
          });
          await this.refresh();
        }),
      );
    });
    box.append(row);
    return box;
  }
}

/** What the agent did, by the tool it used. */
const DID = { shell: "ran", write: "wrote", edit: "edited", read: "read", glob: "looked for", grep: "searched for" };

/**
 * Put a step's result in one line.
 *
 * What the agent returned is described in words; anything else is shown as it is.
 *
 * @param {*} data What the step returned.
 * @param {number} max The most characters to keep.
 * @returns {string} The line.
 */
function gist(data, max) {
  if (data && typeof data === "object" && "turns" in data && "text" in data) return brief(data.text, max);
  if (!data?.tools || !("tokens_in" in data)) return brief(data, max);
  const used = data.tools.map((tool) => `${DID[tool.name] || tool.name} ${tool.input}`).join("; ");
  const did =
    data.status === "asks"
      ? `asks to run ${data.asks.map((ask) => ask.what).join("; ")}`
      : [used, data.status === "done" && `answered: ${data.response}`].filter(Boolean).join(". ");
  const cost = data.tokens_in
    ? `${data.tokens_in.toLocaleString()} tokens in, ${data.tokens_out.toLocaleString()} out. `
    : "";
  return cost + brief(did, max);
}

/**
 * Make one labelled fact.
 *
 * @param {string} label The label.
 * @param {Node} value What to show under it.
 * @returns {HTMLElement} The fact.
 */
function cell(label, value) {
  const box = el("div");
  box.append(el("span", "label", label), value);
  return box;
}

/**
 * Draw the event history as a table that opens.
 *
 * @param {Object[]} events The newest events.
 * @param {number} count How many events there are in all.
 * @returns {HTMLElement} The table, closed.
 */
function history(events, count) {
  const details = el("details");
  details.append(el("summary", "", `Event history: ${count} events, the process's entire state`));
  if (count > events.length) details.append(el("p", "small muted", `The newest ${events.length} are listed.`));
  const table = el("table");
  const head = el("tr");
  ["#", "Time", "Event", "Detail"].forEach((title) => head.append(el("th", "", title)));
  table.append(el("thead"), el("tbody"));
  table.tHead.append(head);
  for (const event of events) {
    const row = el("tr");
    const detail = [event.summary, event.detail, brief(event.data, 120)].filter(Boolean).join(" · ");
    row.append(
      el("td", "mono", event.id),
      el("td", "mono", isoClock(event.time)),
      el("td", "", event.type),
      el("td", "mono", detail),
    );
    table.tBodies[0].append(row);
  }
  details.append(table);
  return details;
}

customElements.define("process-view", ProcessView);
