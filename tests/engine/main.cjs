/** Serves the engine as n8n serves its own: a readiness address, and a web address that starts a run.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
"use strict";
const http = require("node:http");
const Engine = Object.values(require(process.env.ENGINE || "./engine.cjs"))[0];

let executions = 0;
http
  .createServer(async (request, response) => {
    if (request.url === "/healthz/readiness") return response.end("{}");
    let text = "";
    for await (const part of request) text += part;
    const webhookUrl = `http://localhost${request.url}`;
    const engine = new Engine(String(++executions), { headers: request.headers, body: JSON.parse(text), webhookUrl });
    engine.processRunExecutionData({}).catch((error) => console.log(`run failed: ${error.message}`));
    return response.end('{"message":"Workflow was started"}');
  })
  .listen(Number(process.env.N8N_PORT), "127.0.0.1", () => console.log("ready"));
