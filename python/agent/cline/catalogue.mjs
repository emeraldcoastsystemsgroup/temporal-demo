/**
 * Prints what Cline's library knows as JSON: every provider, the fields of its settings, and its models.
 *
 *     node python/agent/cline/catalogue.mjs <the library's folder>
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { pathToFileURL } from "node:url";

const { createGateway } = await import(pathToFileURL(`${process.argv[2]}/dist/index.js`));

/**
 * Keep what the pages show of a model.
 *
 * @param {Object} model The library's entry.
 * @returns {Object} Its name, how much it reads and writes, what it can do, and its price for a million tokens.
 */
function modelOf(model) {
  return {
    id: model.id,
    name: model.name,
    reads: model.contextWindow,
    writes: model.maxOutputTokens,
    can: model.capabilities ?? [],
    price: model.metadata?.pricing,
    released: model.metadata?.releaseDate,
  };
}

/** Whether a model answers in words. The catalogue also has models that draw, speak or only listen. */
const writes = (model) => (model.operation ?? "language") === "language";

const found = createGateway({})
  .listProviders()
  // A provider without fields is another company's program on this computer, with its own sign-in: not an API to call.
  .filter((provider) => provider.metadata?.configFields?.length)
  .map((provider) => ({
    id: provider.id,
    name: provider.name,
    about: provider.description ?? "",
    fields: provider.metadata.configFields,
    free_of_key: Boolean(provider.metadata.apiKeyOptional),
    popular: Boolean(provider.capabilities?.includes("popular")),
    address: provider.api ?? "",
    key_names: provider.apiKeyEnv ?? [],
    docs: provider.docsUrl ?? "",
    default_model: provider.defaultModelId,
    models: provider.models.filter(writes).map(modelOf),
  }))
  .filter((provider) => provider.models.length);

process.stdout.write(JSON.stringify(found));
