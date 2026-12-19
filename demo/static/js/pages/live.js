/** The live code page: asks for everything twice a second, and hands each component its part.
 *
 * The address says which program it shows: `/`, `/?program=release` or `/?program=incident`.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "../components/page-nav.js";
import "../components/status-bar.js";
import "../components/code-view.js";
import "../components/live-controls.js";
import "../components/run-times.js";
import "../components/time-chart.js";
import { api, every, page } from "../lib/api.js";
import { el, render } from "../lib/dom.js";

const PROGRAMS = ["order", "release", "incident"];

const asked = new URLSearchParams(location.search).get("program");
const program = PROGRAMS.includes(asked) ? asked : PROGRAMS[0];
const controls = document.querySelector("live-controls");
const codeView = document.querySelector("code-view");
const chart = document.querySelector("time-chart");
const runs = document.querySelector("run-times");
const webUi = document.getElementById("web-ui");
const editor = document.getElementById("editor");

let chosen = ""; // the run to show; empty for the newest
let code = null;

/** Draw a tab for each program's file. */
function drawFiles() {
  const tabs = PROGRAMS.map((name) => {
    const tab = el("a", name === program ? "file current" : "file", `${name}.py`);
    tab.href = page(name === PROGRAMS[0] ? "/" : `/?program=${name}`);
    return tab;
  });
  render(document.getElementById("programs"), ...tabs);
}

/** Ask for the page's data and show it. */
async function refresh() {
  const wanted = chosen;
  const query = new URLSearchParams({ id: wanted, have: code?.digest ?? "" });
  let data;
  try {
    data = await api(`/api/live/${program}?${query}`);
  } catch (error) {
    controls.failed = error.message;
    return;
  }
  if (wanted !== chosen) return; // another run was chosen while this one was loading
  if (data.code) {
    code = data.code;
    codeView.code = code;
  }
  const run = data.run;
  editor.href = `vscode://file${code.path}:${run?.line?.[0] ?? code.first}`;
  document.getElementById("subtitle").textContent = data.story.subtitle;
  document.getElementById("last").textContent = `The last ${data.story.noun}s`;
  document.getElementById("run").textContent = run?.id ?? "";
  webUi.classList.toggle("hidden", !run);
  if (run) webUi.href = run.url;
  controls.data = data;
  codeView.run = run;
  chart.show(run, data.now);
  runs.show(data.runs, run?.id);
}

/**
 * Show one run from now on.
 *
 * @param {string} id The run's id, or an empty string for the newest.
 */
function choose(id) {
  chosen = id;
  refresh();
}

drawFiles();
controls.addEventListener("started", () => choose(""));
controls.addEventListener("changed", refresh);
runs.addEventListener("select", (event) => choose(event.detail));
every(500, refresh);
