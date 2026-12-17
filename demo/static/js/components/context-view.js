/**
 * <context-view>: what goes back and forth between the harness and the model. It shows the context that is loaded now,
 * message by message and in full, with a line where each turn of the newest post began: that turn sent everything above
 * its line. What follows came back, or was added by the harness, and is sent along with the next turn.
 *
 * `follow(view, chat)` chooses the conversation. Set `turns` to the harness's turns of the newest post, for what each
 * cost and the text being written; `asks` to the harness that has that post; `reads` to the most tokens the model can
 * read; `busy` while it is answering.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { parsed } from "./json-view.js";
import { api, every } from "../lib/api.js";
import { brief, el, render } from "../lib/dom.js";

/** Who each part of the context comes from. */
const WHO = {
  system: "Instructions",
  tools: "Tools on offer",
  user: "Person",
  assistant: "Model",
  tool: "Tool result",
};
/** Where an answer came from, once it is complete. */
const FROM = { assistant: "from the model", tool: "from the harness" };
/** What an unfinished turn waits for. */
const STATE = { asks: "waits for a person", running: "its tool is running" };
const tokens = (count) => `${Math.round(count).toLocaleString()} tokens`;
const sum = (rows, key) => rows.reduce((total, row) => total + row[key], 0);

/** The meter and the list of messages. */
class ContextView extends HTMLElement {
  #turns = [];
  #open = new Set(); // the messages that are unfolded, so a redraw leaves them so
  #trees = new Map(); // one <json-view> for each message that is JSON, for the same reason

  /** Say what will be shown here. */
  connectedCallback() {
    this.#clear();
  }

  /** Stop asking when the element leaves the page. */
  disconnectedCallback() {
    this.stop?.();
  }

  /**
   * Show another conversation.
   *
   * @param {string} view `inside` or `outside`.
   * @param {?string} chat The conversation's id.
   */
  follow(view, chat) {
    this.stop?.();
    this.#turns = [];
    this.#open.clear();
    this.#trees.clear();
    this.rows = null;
    this.last = this.drawn = "";
    this.#clear();
    if (!chat) return;
    this.path = `/api/chat/${view}/${chat}/context`;
    let tick = 0;
    this.stop = every(400, () => (this.busy || tick++ % 8 === 0 ? this.#refresh() : null));
  }

  /**
   * Take the harness's turns of the newest post.
   *
   * @param {Object[]} turns The turns, oldest first.
   */
  set turns(turns) {
    this.#turns = turns;
    this.#draw();
  }

  /** Empty the panel. */
  #clear() {
    this.meter = el("div", "meter");
    this.list = el("ol", "exchange");
    render(this, el("p", "muted small", "Post something to see what the model is sent, and what comes back."));
  }

  /** Ask for the loaded context, and redraw if it changed. */
  async #refresh() {
    const path = this.path;
    const { source, text } = await api(`${path}?harness=${this.asks ?? ""}`);
    if (path !== this.path || !text || (text === this.last && source === this.source)) return;
    this.last = text;
    this.source = source;
    this.rows = rowsOf(JSON.parse(text));
    this.#draw();
  }

  /** Draw the meter and the messages, if something changed. */
  #draw() {
    const key = JSON.stringify([this.last.length, this.source, this.#turns]);
    if (!this.rows || key === this.drawn) return;
    this.drawn = key;
    // Where each turn's answer is in the loaded context. The newest answer joins it only when the next turn is ready.
    const places = this.#turns.map((turn) =>
      this.rows.findIndex((row) => turn.tools.some((tool) => row.ids.includes(tool.id))),
    );
    weigh(this.rows, this.#turns, places);
    const atEnd = this.list.scrollTop + this.list.clientHeight >= this.list.scrollHeight - 40;
    this.#drawMeter(places);
    this.#drawList(places);
    if (!this.list.isConnected) render(this, this.meter, this.list);
    if (atEnd) this.list.scrollTop = this.list.scrollHeight;
  }

  /**
   * Draw how full the context is, and what fills it.
   *
   * @param {number[]} places Where each turn's answer is in the context; -1 when it is not there yet.
   */
  #drawMeter(places) {
    const newest = this.#turns.length - 1;
    const exact = places[newest] < 0 && this.#turns[newest].tokens_in; // counted by the model server
    const total = exact || sum(this.rows, "tokens");
    const share = this.reads
      ? ` of the ${this.reads.toLocaleString()} this model can read (${((100 * total) / this.reads).toFixed(1)}%)`
      : "";
    const bar = el("div", "parts");
    const legend = el("p", "legend row small muted");
    for (const role of Object.keys(WHO)) {
      const part = sum(
        this.rows.filter((row) => row.role === role),
        "tokens",
      );
      if (!part) continue;
      const piece = el("span", role);
      piece.style.flexGrow = part;
      bar.append(piece);
      const entry = el("span");
      entry.append(el("span", `key ${role}`), `${WHO[role]} ${Math.round(part).toLocaleString()}`);
      legend.append(entry);
    }
    render(
      this.meter,
      el("p", "total", `Context loaded now: ${exact ? "" : "about "}${tokens(total)}${share}`),
      bar,
      legend,
      this.source === "temporal"
        ? el("p", "small muted", "The harness has restarted, so this is the last context Temporal stored.")
        : null,
    );
  }

  /**
   * Draw the messages, with a line where each turn began.
   *
   * @param {number[]} places Where each turn's answer is in the context; -1 when it is not there yet.
   */
  #drawList(places) {
    const items = [];
    let turn = 0;
    const first = places.find((place) => place >= 0) ?? this.rows.length;
    this.rows.forEach((row, index) => {
      const here = places.indexOf(index);
      if (here >= 0) while (turn <= here) items.push(this.#line(turn++));
      items.push(this.#message(row, index, index >= first ? FROM[row.role] : ""));
    });
    for (; turn < this.#turns.length; turn++) {
      const { text, tools, done, tokens_out: counted } = this.#turns[turn];
      const written = [text, ...tools.map((tool) => `asks for ${tool.name}: ${tool.input}`)].filter(Boolean).join("\n");
      items.push(this.#line(turn));
      const state = done ? FROM.assistant : STATE[tools.at(-1)?.state] || "being written";
      if (written)
        items.push(
          this.#message(
            { role: "assistant", text: written, tokens: counted, counted, unfinished: !done },
            `turn ${turn}`,
            state,
          ),
        );
    }
    render(this.list, ...items);
  }

  /**
   * Draw the line where a turn began, and what it cost.
   *
   * @param {number} index The turn's place, from 0.
   * @returns {HTMLElement} The line.
   */
  #line(index) {
    const turn = this.#turns[index];
    const item = el("li", "turn");
    item.append(
      el("b", "", `Turn ${index + 1}`),
      turn.error
        ? " sent everything above, and was cut off."
        : turn.tokens_in
          ? ` sent everything above, ${tokens(turn.tokens_in)}, and got ${tokens(turn.tokens_out)} back:`
          : " sent everything above. The model is answering:",
    );
    return item;
  }

  /**
   * Draw one message, which opens to show all of it.
   *
   * @param {Object} row The message.
   * @param {(number|string)} key Names the message, so that it stays open when the list is redrawn.
   * @param {string} note Where it came from, or how it stands.
   * @returns {HTMLElement} The list item.
   */
  #message(row, key, note) {
    const item = el("li", row.role);
    const details = el("details");
    details.open = this.#open.has(key) || Boolean(row.unfinished);
    details.addEventListener("toggle", () => (details.open ? this.#open.add(key) : this.#open.delete(key)));
    const head = el("summary");
    head.append(
      el("span", "role", WHO[row.role] || row.role),
      el("span", "text", brief(row.text.replace(/\s+/g, " "), 150)),
      el(
        "span",
        "small muted",
        [note, row.tokens ? `${row.counted ? "" : "about "}${tokens(row.tokens)}` : ""].filter(Boolean).join(", "),
      ),
    );
    details.append(head, parsed(row.text) ? this.#tree(key, row.text) : el("pre", "", row.text));
    item.append(details);
    return item;
  }

  /**
   * Find or make the tree for a message that is JSON.
   *
   * @param {(number|string)} key Names the message.
   * @param {string} text The message.
   * @returns {HTMLElement} The tree.
   */
  #tree(key, text) {
    if (!this.#trees.has(key)) {
      const tree = document.createElement("json-view");
      tree.setAttribute("bare", "");
      this.#trees.set(key, tree);
    }
    this.#trees.get(key).show(text);
    return this.#trees.get(key);
  }
}

/**
 * Give each message its tokens. The model server counts what each turn sent and answered, so an answer has its own
 * count, and the tool results after it are the rest of the growth to the next turn. Where several messages share one
 * count, or there is none yet, they are weighed by their length.
 *
 * @param {Object[]} rows The messages. Their tokens are filled in.
 * @param {Object[]} turns The harness's turns, with the tokens each sent and received.
 * @param {number[]} places Where each turn's answer is in the context; -1 when it is not there yet.
 */
function weigh(rows, turns, places) {
  const share = (some, count) => {
    const each = count > 0 ? count / Math.max(1, sum(some, "size")) : 0.25;
    for (const row of some) Object.assign(row, { tokens: Math.max(1, row.size * each), counted: false });
  };
  const known = turns.map((turn, index) => ({ ...turn, place: places[index] })).filter((turn) => turn.tokens_in);
  const inside = known.filter((turn) => turn.place >= 0);
  share(rows.slice(0, inside[0]?.place ?? rows.length), known[0]?.tokens_in);
  inside.forEach((turn, index) => {
    const after = known[known.indexOf(turn) + 1];
    Object.assign(rows[turn.place], { tokens: turn.tokens_out, counted: true });
    share(
      rows.slice(turn.place + 1, inside[index + 1]?.place ?? rows.length),
      after ? after.tokens_in - turn.tokens_in - turn.tokens_out : 0,
    );
  });
}

/**
 * Take the request apart into what the model reads, in that order.
 *
 * @param {Object} request The request, as the model was sent it.
 * @returns {Object[]} The messages, with the tools after the instructions. `ids` are those of the tools a message
 *   asked for.
 */
function rowsOf({ messages, tools }) {
  const rows = messages.map((message) => ({
    role: message.role,
    text: words(message),
    ids: (message.tool_calls || []).map((call) => call.id),
  }));
  for (const row of rows) row.size = row.text.length;
  if (tools?.length)
    rows.splice(1, 0, {
      role: "tools",
      text: JSON.stringify(tools, null, 2),
      size: JSON.stringify(tools).length,
      ids: [],
    });
  return rows;
}

/**
 * Write one message as text: what it says, then the tools it asks for.
 *
 * @param {Object} message The message.
 * @returns {string} The text.
 */
function words({ content, tool_calls: calls }) {
  const said = Array.isArray(content) ? content.map((part) => part.text || "").join("\n") : content || "";
  return [said.trim(), ...(calls || []).map((call) => `asks for ${call.function.name}: ${call.function.arguments}`)]
    .filter(Boolean)
    .join("\n");
}

customElements.define("context-view", ContextView);
