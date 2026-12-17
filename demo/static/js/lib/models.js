/**
 * The lists of models and harnesses that several pages offer, from what the server says about them.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */

/**
 * List the models under who provides them, for `choice`.
 *
 * @param {Object[]} models The models, as the server describes them.
 * @returns {Object<string, Object>} Each model's id, with its name and its group.
 */
export function modelOptions(models) {
  return Object.fromEntries(
    models.map(({ id, label, provider, up = true }) => [id, { name: up ? label : `${label} (down)`, group: provider }]),
  );
}

/**
 * List the harnesses, for `choice`. One that is not on this computer is shown, and cannot be chosen.
 *
 * @param {Object[]} harnesses The harnesses, as the server describes them.
 * @returns {Object<string, Object>} Each harness's id, with its name.
 */
export function harnessOptions(harnesses) {
  return Object.fromEntries(
    harnesses.map(({ id, name, installed }) => [
      id,
      { name: installed ? name : `${name} (not installed)`, disabled: !installed },
    ]),
  );
}

/**
 * Find what people call a model or a harness.
 *
 * @param {Object[]} known The models or the harnesses.
 * @param {string} id The one to name.
 * @returns {string} Its name, or its id when it is no longer in the list.
 */
export function nameOf(known, id) {
  return known.find((one) => one.id === id)?.name ?? id;
}
