/**
 * <language-choice>: the language whose workers carry out what the pages start, chosen from a small list.
 *
 * The list comes from `/api/languages`, so another language needs nothing here. The choice is the first part of the
 * page's address, `/java/business`, and choosing another opens the same page under that one (`lib/api.js`). A
 * language that cannot run on this computer is shown but cannot be chosen, and the pointer says what is missing; an
 * address that names it opens the same page in the first language. Where the chosen language does not have every part of the demo
 * yet, a note says how many parts run in the first language instead; each run says so too.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { chooseLanguage, language, languages } from "../lib/api.js";
import { choice, el, render } from "../lib/dom.js";

const LABEL = "The language of the workers that carry out what this page starts";

/** The list of languages in the header. */
class LanguageChoice extends HTMLElement {
  /** Ask which languages there are, and draw the list. */
  async connectedCallback() {
    let list;
    try {
      list = await languages();
    } catch {
      return; // without the list the pages work as before, in the first language
    }
    if (!Array.isArray(list) || !list.length) return;
    const first = list[0];
    const chosen = list.find((one) => one.key === language());
    if (!chosen?.available) {
      chooseLanguage(first.key);
      return;
    }
    const options = Object.fromEntries(
      list.map((one) => [
        one.key,
        { name: one.available ? one.title : `${one.title} (not here)`, disabled: !one.available, hint: one.missing },
      ]),
    );
    const control = choice(options, chosen.key, LABEL, chooseLanguage);
    const missing = list.filter((one) => !one.available).map((one) => `${one.title}: ${one.missing}.`);
    control.title = [LABEL, ...missing].join("\n");
    render(this, el("span", "small muted", "Workers in"), control, this.#rest(chosen, first));
  }

  /**
   * Say which parts of the demo the chosen language leaves to the first one.
   *
   * @param {Object} chosen The chosen language.
   * @param {Object} first The first language.
   * @returns {?HTMLElement} The note, or nothing when the language has every part.
   */
  #rest(chosen, first) {
    if (!chosen.without.length) return null;
    const parts = chosen.without.length;
    const note = el("span", "small muted", `${parts} part${parts > 1 ? "s" : ""} in ${first.title}`);
    note.title = chosen.without.map((one) => `${one.part}: ${one.why}`).join("\n");
    return note;
  }
}

customElements.define("language-choice", LanguageChoice);
