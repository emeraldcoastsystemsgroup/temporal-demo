/** <page-nav>: the tabs to every page, the same on all of them, and the two tools that open in a tab of their own.
 *
 * It also puts the list of languages into the page's header, at its end: every page has these tabs, so every page
 * gets the list.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "./language-choice.js";
import { page } from "../lib/api.js";
import { el, render } from "../lib/dom.js";

const PAGES = [
  ["Live code", "/"],
  ["Demonstrations", "/demonstrations"],
  ["Business processes", "/business"],
  ["Distributed systems", "/distributed"],
  ["Integrations", "/integrations"],
  ["Training", "/training"],
  ["Agent chat", "/chat"],
  ["Performance", "/performance"],
  ["Process monitor", "/watch"],
];
const TOOLS = [
  ["Temporal Web UI", "http://localhost:8233", "Temporal's own view of every workflow"],
  ["n8n", "http://localhost:5678/workflow/trialRequest0001", "Sign in with demo@example.com, password temporal-demo"],
  ["Tickets", "http://localhost:3300/demo/checkout/issues", "Sign in as demo, password temporal-demo"],
];

/** The row of tabs under the header. */
class PageNav extends HTMLElement {
  /** Draw the tabs, with the current page marked. */
  connectedCallback() {
    const pages = PAGES.map(([label, address]) => {
      const link = el("a", page(address) === location.pathname ? "current" : "", label);
      link.href = page(address);
      return link;
    });
    const tools = TOOLS.map(([label, address, hint]) => {
      const link = el("a", "tool", `${label} ↗`);
      Object.assign(link, { href: address, target: "_blank", rel: "noopener", title: hint });
      return link;
    });
    render(this, ...pages, ...tools);
    const header = document.querySelector("header.header");
    if (header && !header.querySelector("language-choice")) header.append(el("language-choice"));
  }
}

customElements.define("page-nav", PageNav);
