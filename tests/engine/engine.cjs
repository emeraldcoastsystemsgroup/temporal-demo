/** An engine that runs nodes in a loop, with the same two methods as n8n's, to test python/n8n/attach.cjs without n8n.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
"use strict";
const files = require("node:fs");

const tries = new Map(); // how often each node has run, by its name

/**
 * Make the error that a node of n8n throws when a system answers with an error.
 *
 * @param {number} status The HTTP status.
 * @param {string} text What the system said.
 * @returns {Error} The error.
 */
function apiError(status, text) {
  return Object.assign(new Error(text), { name: "NodeApiError", httpCode: String(status) });
}

/** Runs the nodes of one workflow, one after the other. */
class Engine {
  /**
   * Prepare a run.
   *
   * @param {string} execution The ID of this run.
   * @param {object} request The web request that started it. Its body names the nodes.
   */
  constructor(execution, request) {
    this.execution = execution;
    this.request = request;
  }

  /**
   * Run one node and note it down. Its name says how it behaves: "slow" takes 1.5 seconds, "busy" works at the third
   * try, "refused" never works. The parameters are n8n's, with n8n's names.
   *
   * @param {object} workflow Not used here.
   * @param {{node: object, data: object}} executionData The node and its input.
   * @param {object} runExecutionData Not used here.
   * @param {number} runIndex Not used here.
   * @param {{executionId: string}} additionalData Holds the ID of the run.
   * @param {string} mode How the run was started.
   * @returns {Promise<object>} The node's output.
   */
  async runNode(workflow, executionData, runExecutionData, runIndex, additionalData, mode) {
    const { node, data } = executionData;
    if (node.name.startsWith("slow")) await new Promise((resolve) => setTimeout(resolve, 1500));
    const tried = (tries.get(node.name) || 0) + 1;
    tries.set(node.name, tried);
    if (node.name.startsWith("busy") && tried < 3) throw apiError(503, "busy");
    if (node.name.startsWith("refused")) throw apiError(422, "no");
    files.appendFileSync(process.env.LOG, `${node.name}\n`);
    return {
      data: node.name === "trigger" ? data.main : [[{ json: { from: node.name, after: data.main[0][0].json.from } }]],
    };
  }

  /**
   * Run every node, each with the output of the one before.
   *
   * @returns {Promise<object>} How the run ended, in the form n8n uses.
   */
  processRunExecutionData() {
    return (async () => {
      let data = [[{ json: this.request }]];
      for (const name of ["trigger", ...this.request.body.nodes]) {
        const node = { name, parameters: { httpMethod: "POST" } };
        ({ data } = await this.runNode(
          {},
          { node, data: { main: data } },
          {},
          0,
          { executionId: this.execution },
          "webhook",
        ));
      }
      files.appendFileSync(process.env.LOG, `end after ${data[0][0].json.from}\n`);
      return { data: { resultData: {} } };
    })();
  }
}
exports.Engine = Engine;
