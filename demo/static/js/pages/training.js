/** The training page: questions on the left, the run and its process in the middle, the table and the run on the right.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "../components/page-nav.js";
import "../components/process-view.js";
import "../components/question-list.js";
import "../components/run-log.js";
import "../components/status-bar.js";
import "../components/training-facts.js";
import "../components/worker-panel.js";

const runLog = document.querySelector("run-log");
const view = document.querySelector("process-view");
const facts = document.querySelector("training-facts");

document.addEventListener("run", (event) => {
  runLog.runId = event.detail;
});
for (const name of ["workflow", "open-process"]) {
  document.addEventListener(name, (event) => {
    view.workflowId = event.detail;
    facts.workflowId = event.detail;
  });
}
