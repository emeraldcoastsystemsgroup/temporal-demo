/**
 * The performance page: one answer on a time axis, its inputs on another model, and what the model chooses overall.
 *
 * The address says which conversation it shows: `/performance?view=inside&id=1216101500&number=2`. Without one it is
 * the conversation that was open on the Agent chat page, or the newest.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "../components/page-nav.js";
import "../components/status-bar.js";
import "../components/action-table.js";
import "../components/chat-list.js";
import "../components/model-compare.js";
import "../components/model-default.js";
import "../components/time-chart.js";
import { api, every, page } from "../lib/api.js";
import { button, el, render } from "../lib/dom.js";

/** Where the Agent chat page keeps which conversation was open. */
const LAST_OPENED = "agent-chat-last-opened";

const chats = document.querySelector("chat-list");
const chart = document.querySelector("time-chart");
const compare = document.querySelector("model-compare");
const current = document.querySelector("model-default");
const actions = document.querySelector("action-table");
const webUi = document.getElementById("web-ui");

let shown = null; // the conversation and the post that was chosen; post 0 is the newest, whichever that is
let number = 0; // the post that is on the page
let busy = false; // whether something about it still changes
let counted = ""; // the answer that the counts include

/**
 * Show one post of a conversation.
 *
 * @param {string} view `inside` or `outside`.
 * @param {string} chat The conversation's id.
 * @param {number} post The post's number. Zero for the newest.
 */
async function open(view, chat, post = 0) {
  shown = { view, chat, number: post };
  chats.selected = shown;
  await refresh();
}

/** Ask for the post and show it. */
async function refresh() {
  if (!shown) return;
  const wanted = shown;
  const data = await api(`/api/performance/${wanted.view}/${wanted.chat}/${wanted.number}`);
  if (wanted !== shown) return; // another one was chosen while this one was loading
  number = data.number;
  busy = Boolean(data.run && !data.run.ended) || Boolean(data.comparison?.running);
  history.replaceState(null, "", page(`/performance?view=${wanted.view}&id=${wanted.chat}&number=${number}`));
  drawPosts(data.posts);
  document.getElementById("asked").textContent = data.text;
  document.getElementById("answered-by").textContent = data.run ? `answered by ${data.harness}` : "";
  webUi.classList.toggle("hidden", !data.run);
  webUi.href = data.url;
  chart.show(data.run, data.now);
  render(document.getElementById("findings"), ...data.findings.map((finding) => el("li", "", finding)));
  compare.show(data.turns, data.comparison);
  if (counted !== `${data.url} ${busy}`) {
    counted = `${data.url} ${busy}`;
    await count();
  }
}

/**
 * Draw a button for each post of the conversation.
 *
 * @param {number} posts How many there are.
 */
function drawPosts(posts) {
  const host = document.getElementById("posts");
  if (host.dataset.posts === `${number} ${posts}`) return;
  host.dataset.posts = `${number} ${posts}`;
  const choices = Array.from({ length: posts }, (_, place) =>
    button(`Post ${place + 1}`, `small ${place + 1 === number ? "primary" : ""}`, () =>
      open(shown.view, shown.chat, place + 1),
    ),
  );
  render(host, ...(posts > 1 ? choices : []));
}

/** Count the actions over all answers again. */
async function count() {
  const data = await api("/api/performance/actions");
  document.getElementById("counted").textContent = `over the last ${data.posts} answers`;
  actions.show(data);
}

/** Ask for the models and the monthly check. */
async function refreshModels() {
  const state = await api("/api/performance/models");
  compare.models = state;
  current.state = state;
}

/** Choose what to show first. */
async function begin() {
  const asked = new URLSearchParams(location.search || localStorage.getItem(LAST_OPENED) || "");
  const view = asked.get("view") === "outside" ? "outside" : "inside";
  try {
    if (!asked.get("id")) throw new Error("no conversation was asked for");
    await open(view, asked.get("id"), Number(asked.get("number") ?? 0));
  } catch {
    const [newest] = await api("/api/chat/conversations");
    if (newest) await open(newest.view, newest.chat);
    else await count();
  }
}

chats.addEventListener("open-chat", ({ detail }) => open(detail.view, detail.chat));
compare.addEventListener("compare", async ({ detail }) => {
  const { view, chat } = shown;
  await api("/api/performance/comparisons", { method: "POST", body: { view, chat, number, ...detail } });
  busy = true;
});
compare.addEventListener("use-model", async ({ detail: model }) => {
  await api("/api/performance/models/default", { method: "POST", body: { model } });
  await refreshModels();
});
compare.addEventListener("models-changed", refreshModels);
current.addEventListener("changed", refreshModels);

await refreshModels();
await begin();
every(2000, refreshModels);
let tick = 0;
every(1000, () => (busy || tick++ % 5 === 0 ? refresh() : null));
