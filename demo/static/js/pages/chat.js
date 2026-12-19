/**
 * The agent chat page: the conversation, what Temporal sees and stores of it, and what the workflow and the model
 * exchange.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "../components/page-nav.js";
import "../components/chat-list.js";
import "../components/chat-panel.js";
import "../components/context-view.js";
import "../components/turns-view.js";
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
const turns = document.querySelector("turns-view");
const context = document.querySelector("context-view");
const stored = document.querySelector("stored-view");
const workspace = document.querySelector("workspace-view");
const note = document.getElementById("break-note");

let followed = "";

chat.addEventListener("chat", ({ detail }) => {
  turns.busy = context.busy = stored.busy = detail.busy;
  const query = detail.chat ? `?id=${detail.chat}` : "";
  if (query === followed) return;
  followed = query;
  history.replaceState(null, "", page(`/chat${query}`));
  localStorage.setItem(LAST_OPENED, query);
  chats.selected = detail;
  turns.follow(detail.chat);
  context.follow(detail.chat);
  workspace.follow(detail.chat);
});
chats.addEventListener("open-chat", ({ detail }) => chat.open(detail.chat));
document.getElementById("new-chat").append(button("New", "small", () => chat.open(null)));
chat.addEventListener("post", ({ detail }) => {
  if (detail) process.workflowId = `post-${detail.chat}-${detail.number}`;
  else process.removeAttribute("workflow-id");
  stored.show(detail);
});
chat.addEventListener("answers", ({ detail: { model } }) => {
  context.reads = model?.reads;
  document.getElementById("answers").textContent = model ? `${model.name} at ${model.server}` : "";
});
turns.addEventListener("live", ({ detail: newest }) => {
  chat.live = newest.at(-1) || null;
  context.turns = newest;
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
      const killed = await api(`/api/chat/${chat.chat}/crash`, { method: "POST" });
      note.textContent =
        `Killed ${killed.name} (process ${killed.pid}). ` +
        "The step it was running is tried again on another worker in about 3 s; finished steps are not.";
    }),
    button(down ? "Bring the model back" : "Take the model down", down ? "small primary" : "small danger", async () => {
      await api("/api/chat/model", { method: "POST", body: { down: !down } });
      note.textContent = down
        ? "The model is back; the next attempt goes through."
        : "The model now answers 503. Temporal retries the model call by its policy, for as long as it takes.";
      await drawSwitches();
    }),
  );
}

drawSwitches();
const asked = new URLSearchParams(location.search || localStorage.getItem(LAST_OPENED) || "");
const id = asked.get("id");
chat.open(id).catch(async () => {
  await chat.open(null);
  note.textContent = `Temporal does not have conversation ${id} any more.`;
});
