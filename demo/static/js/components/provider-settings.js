/**
 * <provider-settings>: set up where models come from. Choose the API provider, fill in what it needs, choose a model,
 * and try it with one small call. When it answers it is in every list of models.
 *
 * The providers, their fields and their models come from Cline's open-source library; this file knows none by name.
 *
 * Call `open()` to show it. Fires "changed" when a model was added or removed, with { model }: the id of the new one.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import "./search-choice.js";
import { api } from "../lib/api.js";
import { button, choice, el, render } from "../lib/dom.js";

/** What a model can do, as the library names it, and as the page says it. */
const ABILITIES = { tools: "calls tools", images: "sees pictures", reasoning: "can think first" };

/** Write a number of tokens in short: 131072 is "131K". */
const tokens = (count) => (count >= 1e6 ? `${+(count / 1e6).toFixed(1)}M` : `${Math.round(count / 1000)}K`);

/** Write a price for a million tokens. */
const price = (dollars) => `$${+dollars.toFixed(3)}`;

/**
 * Say what is known about a model, in one line.
 *
 * @param {Object} model The model, as the server describes it.
 * @returns {string} How much it reads, its price, and what it can do.
 */
function facts(model) {
  const { input, output } = model.price ?? {};
  return [
    model.reads && `reads ${tokens(model.reads)}`,
    output !== undefined && `${price(input)} in, ${price(output)} out`,
    ...(model.can ?? []).map((ability) => ABILITIES[ability]),
  ]
    .filter(Boolean)
    .join(" · ");
}

/** The form, in a window over the page. */
class ProviderSettings extends HTMLElement {
  #typed = {}; // what a person changed, by the field's path

  /** Build the window once. */
  connectedCallback() {
    if (this.window) return;
    this.window = el("dialog", "settings");
    this.provider = el("search-choice");
    this.provider.addEventListener("choose", ({ detail }) => this.#show(detail));
    this.form = el("div");
    const head = el("header");
    head.append(
      el("h2", "", "API provider"),
      button("Close", "small push", () => this.window.close()),
    );
    const body = el("div", "body");
    body.append(this.provider, this.form);
    this.window.append(head, body);
    this.append(this.window);
    this.provider.label = "Choose an API provider";
  }

  /** Show the window. */
  async open() {
    this.window.showModal();
    const { providers, library } = await api("/api/providers");
    const group = ({ in_use: used, local, popular }) =>
      used ? "Set up" : local ? "This computer" : popular ? "Most used" : "All others";
    const order = ["Set up", "This computer", "Most used", "All others"];
    this.provider.options = providers
      .map((one) => ({
        id: one.id,
        name: one.name,
        group: group(one),
        note: one.in_use ? `${one.in_use} ${one.in_use === 1 ? "model" : "models"}` : "",
      }))
      .sort(
        (left, right) => order.indexOf(left.group) - order.indexOf(right.group) || left.name.localeCompare(right.name),
      );
    if (this.provider.value) return;
    const says = library
      ? `${providers.length} providers. Type a part of a name. Keys are kept in .env on this computer.`
      : `${providers.length} providers. Install Cline (npm install -g cline) for some two hundred more.`;
    render(this.form, el("p", "muted small", says));
  }

  /**
   * Show one provider's form.
   *
   * @param {string} id The provider's id.
   * @param {HTMLElement} [note] What to say under the buttons.
   */
  async #show(id, note) {
    this.#typed = {};
    render(this.form, el("p", "muted small", "Asking for its models…"));
    const data = await api(`/api/providers/${encodeURIComponent(id)}`);
    if (id !== this.provider.value) return; // another one was chosen while this one was loading
    const about = el("p", "muted small", `${data.about ? `${data.about.replace(/\.$/, "")}. ` : ""}Called by `);
    about.append(`${data.called}. `);
    if (data.docs) {
      const link = el("a", "", "Its documentation, and where to get a key ↗");
      Object.assign(link, { href: data.docs, target: "_blank", rel: "noopener noreferrer" });
      about.append(link);
    }
    this.model = el("search-choice");
    this.model.setAttribute("free", "");
    const known = el("p", "muted small", "");
    const explain = () => {
      const chosen = data.models.find((model) => model.id === this.model.value);
      known.textContent = chosen ? facts(chosen) : "";
    };
    this.model.addEventListener("choose", explain);
    this.note = note ?? el("p", "note hidden");
    render(
      this.form,
      about,
      ...data.fields.map((field) => this.#field(field)),
      this.#labelled("Model", this.model),
      known,
      this.#actions(data),
      this.note,
      this.#inUse(data),
    );
    this.model.label = "Choose a model, or type its name";
    this.model.options = data.models.map((model) => ({ id: model.id, name: model.name, note: facts(model) }));
    const first = data.in_use.at(-1)?.served ?? data.suggested;
    this.model.value = data.models.some((model) => model.id === first) ? first : (data.models[0]?.id ?? "");
    explain();
  }

  /**
   * Put a name in front of a control.
   *
   * @param {string} name The name.
   * @param {HTMLElement} control The control.
   * @param {string} [hint] What to write under it.
   * @returns {HTMLElement} Both, as a row.
   */
  #labelled(name, control, hint) {
    const row = el("label", "field");
    row.append(el("span", "", name), control);
    if (hint) row.append(el("small", "muted", hint));
    return row;
  }

  /**
   * Draw one field of the provider's settings, by its type.
   *
   * @param {Object} field The field, as the library describes it, with what is in it.
   * @returns {HTMLElement} The row.
   */
  #field(field) {
    const { path, label, type, options, value, secret, saved, placeholder, description, required } = field;
    const change = (entered) => (this.#typed[path] = entered);
    let control;
    if (type === "select") {
      const names = Object.fromEntries(options.map((option) => [option.value, option.label]));
      control = choice(names, value, label, change);
    } else {
      control = el("input");
      control.type = type === "boolean" ? "checkbox" : type;
      control.autocomplete = secret ? "new-password" : "off";
      if (type === "boolean") control.checked = value === "true" || value === true;
      else control.value = value;
      control.placeholder = secret && saved ? "Saved. Type another to replace it." : (placeholder ?? "");
      control.addEventListener("input", () => change(type === "boolean" ? control.checked : control.value));
    }
    return this.#labelled(required ? `${label} (needed)` : label, control, description);
  }

  /**
   * Draw the button that keeps the settings and tries the model.
   *
   * @param {Object} data The provider.
   * @returns {HTMLElement} The row.
   */
  #actions(data) {
    const row = el("div", "row");
    row.append(
      button("Save, try it and use it", "primary", async () => {
        const model = this.model.value;
        const label = data.models.find((one) => one.id === model)?.name ?? "";
        this.#say("", "Asking the model for one word…");
        try {
          const body = { values: this.#typed, model, label: label === model ? "" : label };
          const { works, says } = await api(`/api/providers/${encodeURIComponent(data.id)}`, { method: "POST", body });
          this.#say(works ? "good" : "bad", says);
          if (!works) return;
          await this.#show(data.id, this.note);
          this.dispatchEvent(new CustomEvent("changed", { detail: { model: this.#idOf(data, model) } }));
        } catch (error) {
          this.#say("bad", error.message);
        }
      }),
    );
    return row;
  }

  /**
   * Work out the id a model has in the lists.
   *
   * @param {Object} data The provider.
   * @param {string} served The model's name at the provider.
   * @returns {string} The id.
   */
  #idOf(data, served) {
    return data.local ? served : `${data.id}/${served}`;
  }

  /**
   * List the provider's models that are in use, each with a button that removes it.
   *
   * @param {Object} data The provider.
   * @returns {?HTMLElement} The list, or null when there is none.
   */
  #inUse(data) {
    if (!data.in_use.length) return null;
    const list = el("ul", "in-use");
    for (const model of data.in_use) {
      const row = el("li");
      row.append(
        el("span", "", model.label),
        el("code", "small muted", model.served),
        button("Remove", "small push", async () => {
          await api("/api/providers/models/remove", { method: "POST", body: { model: model.id } });
          await this.#show(data.id);
          this.dispatchEvent(new CustomEvent("changed", { detail: {} }));
        }),
      );
      list.append(row);
    }
    const box = el("div");
    box.append(el("h3", "", "In use"), list);
    return box;
  }

  /**
   * Say how it went.
   *
   * @param {string} kind `good`, `bad` or nothing.
   * @param {string} text What to say.
   */
  #say(kind, text) {
    this.note.className = `note ${kind}`;
    this.note.textContent = text;
  }
}

customElements.define("provider-settings", ProviderSettings);
