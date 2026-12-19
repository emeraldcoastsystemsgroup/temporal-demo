/** The business page: questions on the left, the run and its process in the middle, the systems on the right.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "../components/page-nav.js";
import "../components/pod-list.js";
import "../components/process-list.js";
import "../components/process-map.js";
import "../components/process-view.js";
import "../components/question-list.js";
import "../components/run-log.js";
import "../components/status-bar.js";
import "../components/system-facts.js";
import "../components/worker-panel.js";

const runLog = document.querySelector("run-log");
const view = document.querySelector("process-view");
const list = document.querySelector("process-list");
const facts = document.querySelector("system-facts");

/**
 * Show one workflow in every panel of the page.
 *
 * @param {string} id The workflow's id.
 */
function show(id) {
  view.workflowId = id;
  list.selected = id;
  facts.workflowId = id;
}

document.addEventListener("run", (event) => {
  runLog.runId = event.detail;
});
document.addEventListener("workflow", (event) => show(event.detail));
document.addEventListener("open-process", (event) => show(event.detail));
list.addEventListener("select", (event) => show(event.detail));
