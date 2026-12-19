/** The demonstrations page: questions on the left, the run and the process view in the middle, workers on the right.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "../components/page-nav.js";
import "../components/question-list.js";
import "../components/run-log.js";
import "../components/process-view.js";
import "../components/process-list.js";
import "../components/worker-panel.js";
import "../components/status-bar.js";
import "../components/scale-results.js";
import { page } from "../lib/api.js";

const runLog = document.querySelector("run-log");
const view = document.querySelector("process-view");
const list = document.querySelector("process-list");
const watchLink = document.getElementById("watch-link");

/**
 * Show one workflow in every panel of the page.
 *
 * @param {string} id The workflow's id.
 */
function show(id) {
  view.workflowId = id;
  list.selected = id;
  watchLink.href = page(`/watch?id=${encodeURIComponent(id)}`);
  watchLink.classList.remove("hidden");
}

document.addEventListener("run", (event) => {
  runLog.runId = event.detail;
});
document.addEventListener("workflow", (event) => show(event.detail));
document.addEventListener("open-process", (event) => show(event.detail));
list.addEventListener("select", (event) => show(event.detail));
