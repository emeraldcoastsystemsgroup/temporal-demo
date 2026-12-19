/**
 * The lists of models that several pages offer, from what the server says about them.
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
 * Find what people call a model.
 *
 * @param {Object[]} known The models.
 * @param {string} id The one to name.
 * @returns {string} Its name, or its id when it is no longer in the list.
 */
export function nameOf(known, id) {
  return known.find((one) => one.id === id)?.name ?? id;
}
