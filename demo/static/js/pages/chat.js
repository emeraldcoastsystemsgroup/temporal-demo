/**
 * The agent chat page: the conversation, what Temporal sees and stores of it, and what the harness and the model
 * exchange.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "../components/page-nav.js";
import "../components/chat-list.js";
import "../components/chat-panel.js";
import "../components/context-view.js";
import "../components/harness-view.js";
import "../components/process-view.js";
import "../components/status-bar.js";
import "../components/stored-view.js";
import "../components/worker-panel.js";
import "../components/workspace-view.js";
import { api, page } from "../lib/api.js";
import { button, render } from "../lib/dom.js";

/** Where the browser keeps which conversation was open, so that coming back to the page opens it again. */
const LAST_OPENED = "agent-chat-last-opened";

const chats = document.querySelector("chat-list");
const chat = document.querySelector("chat-panel");
const process = document.querySelector("process-view");
const harness = document.querySelector("harness-view");
const context = document.querySelector("context-view");
const stored = document.querySelector("stored-view");
const workspace = document.querySelector("workspace-view");
const note = document.getElementById("break-note");

/** Name the workflow that answers a post. */
const workflowOf = ({ view, chat: id, number }) => (view === "inside" ? `post-${id}-${number}` : `chat-${id}`);
let followed = "";

chat.addEventListener("chat", ({ detail }) => {
  harness.busy = context.busy = stored.busy = detail.busy;
  harness.asks = context.asks = detail.harness;
  const query = detail.chat ? `?view=${detail.view}&id=${detail.chat}` : `?view=${detail.view}`;
  if (query === followed) return;
  followed = query;
  history.replaceState(null, "", page(`/chat${query}`));
  localStorage.setItem(LAST_OPENED, query);
  chats.selected = detail;
  harness.follow(detail.view, detail.chat);
  context.follow(detail.view, detail.chat);
  workspace.follow(detail.view, detail.chat);
});
chats.addEventListener("open-chat", ({ detail }) => chat.open(detail.view, detail.chat));
document.getElementById("new-chat").append(button("New", "small", () => chat.open(chat.view, null)));
chat.addEventListener("post", ({ detail }) => {
  if (detail) process.workflowId = workflowOf(detail);
  else process.removeAttribute("workflow-id");
  stored.show(detail);
});
chat.addEventListener("answers", ({ detail: { harness: program, model } }) => {
  context.reads = model?.reads;
  document.getElementById("answers").textContent =
    program && model ? `${program.name} with ${model.name} at ${model.server}` : "";
});
harness.addEventListener("live", ({ detail: turns }) => {
  chat.live = turns.at(-1) || null;
  context.turns = turns;
});
process.addEventListener("process-change", ({ detail }) => {
  chat.process = detail;
});
process.addEventListener("open-process", ({ detail }) => {
  process.workflowId = detail;
});

/** Draw the buttons that break things on purpose. */
async function drawSwitches() {
  const { model_down: down } = await api("/api/chat");
  render(
    document.getElementById("break"),
    button("Crash the worker", "small danger", async () => {
      if (!chat.chat) throw new Error("Post something first, then press this while the agent is working.");
      const killed = await api(`/api/chat/${chat.view}/${chat.chat}/crash`, { method: "POST" });
      note.textContent =
        `Killed ${killed.name} (process ${killed.pid}). ` +
        "The harness works on; another worker joins it in about 3 s.";
    }),
    button("Crash the harness", "small danger", async () => {
      const killed = await api("/api/chat/harness/crash", { method: "POST" });
      note.textContent =
        `Killed the harness (process ${killed.pid}) and all it was running. ` +
        "It is starting again; the activity retries until it answers.";
    }),
    button(down ? "Bring the model back" : "Take the model down", down ? "small primary" : "small danger", async () => {
      await api("/api/chat/model", { method: "POST", body: { down: !down } });
      note.textContent = down
        ? "The model is back; the next attempt goes through."
        : "The model now answers 503. From inside, Temporal retries the turn. " +
          "From outside, the harness retries by itself.";
      await drawSwitches();
    }),
  );
}

drawSwitches();
const asked = new URLSearchParams(location.search || localStorage.getItem(LAST_OPENED) || "");
const [view, id] = [asked.get("view") === "outside" ? "outside" : "inside", asked.get("id")];
chat.open(view, id).catch(async () => {
  await chat.open(view, null);
  note.textContent = `Temporal does not have conversation ${id} any more.`;
});
