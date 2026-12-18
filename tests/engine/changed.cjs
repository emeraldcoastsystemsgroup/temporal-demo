/** The same engine, after an update that renamed a parameter python/n8n/attach.cjs relies on.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
"use strict";
const files = require("node:fs");

const update = { exports: {} };
const source = files.readFileSync(`${__dirname}/engine.cjs`, "utf8").replaceAll("executionData", "item");
new Function("module", "exports", "require", source)(update, update.exports, require);
module.exports = update.exports;
