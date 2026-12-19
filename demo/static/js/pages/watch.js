/** The watch page: any process, chosen from the list or given as ?id=, in the reusable process view.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "../components/process-map.js";
import "../components/page-nav.js";
import "../components/process-view.js";
import "../components/process-list.js";
import "../components/status-bar.js";
import { page } from "../lib/api.js";

const view = document.querySelector("process-view");
const list = document.querySelector("process-list");

/**
 * Show one workflow, and put its id in the page's address.
 *
 * @param {string} id The workflow's id.
 */
function show(id) {
  view.workflowId = id;
  list.selected = id;
  history.replaceState(null, "", page(`/watch?id=${encodeURIComponent(id)}`));
}

const initial = new URLSearchParams(location.search).get("id");
if (initial) show(initial);
view.addEventListener("open-process", (event) => show(event.detail));
list.addEventListener("select", (event) => show(event.detail));
