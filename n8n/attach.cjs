/**
 * Attaches itself to n8n, and puts a Temporal activity around every node that a workflow runs.
 *
 *     NODE_OPTIONS="--require /attach/attach.cjs" n8n start
 *
 * Neither n8n nor its workflows are changed or know about it. While n8n loads its own code, this file looks for a class
 * that runs nodes, reads the names of that method's parameters from its source, and puts itself in front of it:
 *
 *     n8n's loop                     this file                                        Temporal
 *     ----------                     ---------                                        --------
 *     the first node of a run   ->   start a workflow for this run               ->   N8nWorkflow (n8n/workflow.py)
 *     for each node:
 *       runNode(...)            ->   hold until told to go                       <-   an activity, "run step n", starts
 *                                    is its output recorded already? return that
 *                                    otherwise run n8n's own runNode
 *                                    a system was not there? run it again later  <->  the activity fails and is retried
 *       the next node, or the end -> hand the output over                        ->   the activity completes
 *
 * If n8n dies, the same request is sent to it again, with the recorded outputs: the nodes that were done return them
 * without running, and the run goes on at the node where it stopped. This is how Temporal recovers its own workflows.
 *
 * It covers runs that a webhook started, because only a request can be sent again. All others run as usual. The header
 * X-Temporal-Workflow may name the workflow; with the value "none" the run is left alone.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
"use strict";
const http = require("node:http");
const Module = require("node:module");

const TEMPORAL_ADDRESS = process.env.TEMPORAL_HTTP || "http://temporal:7243";
const TEMPORAL_NAMESPACE = process.env.TEMPORAL_NAMESPACE || "default";
const TASK_QUEUE = process.env.TEMPORAL_TASK_QUEUE || "n8n";
const N8N_ADDRESS = `http://127.0.0.1:${process.env.N8N_PORT || 5678}`;
const ATTACH_PORT = Number(process.env.ATTACH_PORT || 5699); // where the worker reaches this file
const WORKFLOW_HEADER = "x-temporal-workflow";
const KEEP_FINISHED_MS = 10 * 60 * 1000; // how long a finished run can still be asked about
const RETRYABLE_STATUS = new Set([408, 409, 425, 429]); // the answers below 500 that do not mean "no"

/**
 * What a step gave: its output, or the error that n8n has to handle.
 * @typedef {{node: string, output?: any, error?: {name: string, message: string}}} StepResult
 */

/**
 * Write a line to n8n's log.
 *
 * @param {string} text The line.
 */
function log(text) {
  console.log(`[temporal] ${text}`);
}

/**
 * Wait for some time.
 *
 * @param {number} milliseconds How long.
 * @returns {Promise<void>} Resolves when the time is over.
 */
function pause(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

// ------------------------------------------------------------------------------------------------ one run

/** One run of a workflow: how far n8n's loop is, which step Temporal asked for, and what the finished ones gave. */
class Run {
  /** Every run this process knows, by its Temporal workflow ID. */
  static all = new Map();

  attached = false; // whether n8n's loop has joined this run
  position = 0; // the step that n8n's loop comes to next
  nodes = []; // the node of each step the loop has come to
  asked = -1; // the step Temporal wants to run now
  failure = null; // why the step just tried did not work, if Temporal is to try it again
  ended = null; // set when n8n's run is over: { error }

  /**
   * Remember a run.
   *
   * @param {string} id The ID of the Temporal workflow that goes with it.
   * @param {StepResult[]} finished The steps that are recorded already, when n8n runs it again.
   */
  constructor(id, finished = []) {
    this.id = id;
    this.finished = finished;
    this.#renewSignal();
    Run.all.set(id, this);
  }

  /** Make the promise that the next change resolves. */
  #renewSignal() {
    this.changed = new Promise((resolve) => {
      this.signalChange = resolve;
    });
  }

  /**
   * Change some fields and wake everyone who waits for a change.
   *
   * @param {Partial<Run>} values The fields and their new values.
   */
  #change(values) {
    Object.assign(this, values);
    const { signalChange } = this;
    this.#renewSignal();
    signalChange();
  }

  /**
   * Wait until something is true.
   *
   * @param {() => any} condition Looked at again after every change.
   */
  async #until(condition) {
    while (!condition()) await this.changed;
  }

  /**
   * n8n's loop has come to a node: give it the recorded output, or run the node when Temporal says go.
   *
   * @param {string} node The node's name.
   * @param {() => Promise<any>} runNode Runs the node as n8n does.
   * @returns {Promise<any>} The node's output.
   * @throws {Error} If the node failed for good, the workflow was changed during the run, or the run has ended.
   */
  async step(node, runNode) {
    const number = this.position++;
    this.nodes[number] = node;
    this.#change({});
    const recorded = this.finished[number];
    if (recorded && recorded.node !== node) {
      const change = `step ${number + 1} was "${recorded.node}" and is now "${node}"`;
      throw new Error(`the workflow was changed during this run: ${change}`);
    }
    if (recorded) return replay(recorded);
    for (;;) {
      await this.#until(() => this.asked === number || this.ended);
      if (this.ended) throw new Error("the run has ended");
      try {
        const output = await runNode();
        this.finished[number] = { node, output: JSON.parse(JSON.stringify(output)) };
        this.#change({ asked: -1 });
        return output;
      } catch (error) {
        if (!isFinal(error)) {
          this.#change({ asked: -1, failure: describe(error) });
          continue;
        }
        this.finished[number] = { node, error: { name: error.name, message: describe(error) } };
        this.#change({ asked: -1 });
        throw error;
      }
    }
  }

  /**
   * Temporal asks for a step. Answers when it is done and it is known what follows, or when it must be tried again.
   *
   * @param {number} number Which step, counted from 0.
   * @returns {Promise<object>} `status` is "done", with the step's result and the `next` node (null at the end of the
   *   run); "failed", with the reason to try again; or "ended", when the run is over without this step.
   */
  async ask(number) {
    const isOver = () => this.finished[number] && (this.nodes[number + 1] || this.ended);
    if (!isOver()) this.#change({ asked: number, failure: null });
    await this.#until(() => isOver() || this.failure || this.ended);
    if (isOver()) return { status: "done", ...this.finished[number], next: this.nodes[number + 1] || null };
    if (this.failure) return { status: "failed", reason: this.failure };
    return { status: "ended", reason: this.ended.error || "the run was stopped in n8n" };
  }

  /**
   * n8n's run is over. It can be asked about for some time, then it is forgotten.
   *
   * @param {Error} [error] Why it failed, if it did.
   */
  end(error) {
    this.#change({ ended: { error: error ? describe(error) : "" } });
    setTimeout(() => Run.all.delete(this.id), KEEP_FINISHED_MS).unref();
  }
}

/**
 * Give n8n a recorded result as if the node had just run.
 *
 * @param {StepResult} result What was recorded.
 * @returns {any} The node's output.
 * @throws {Error} The recorded error, if the node failed for good.
 */
function replay({ output, error }) {
  if (error) throw Object.assign(new Error(error.message), { name: error.name });
  return output;
}

/**
 * Say what went wrong, with the status code when a system answered.
 *
 * @param {Error} error An error from one of n8n's nodes.
 * @returns {string} One line.
 */
function describe(error) {
  const status = Number(error.httpCode);
  const text = [error.message, error.description].filter(Boolean).join(": ");
  return status ? `HTTP ${status}: ${text}` : text || String(error);
}

/**
 * Tell whether trying again is pointless: the system said no, or the node is set up wrongly. n8n handles such an error.
 *
 * @param {Error} error An error from one of n8n's nodes.
 * @returns {boolean} False when the step should be tried again.
 */
function isFinal(error) {
  const status = Number(error.httpCode);
  return error.name === "NodeOperationError" || (status >= 400 && status < 500 && !RETRYABLE_STATUS.has(status));
}

// ------------------------------------------------------------------------------------------------ Temporal

/**
 * Start the workflow that goes with a run, over Temporal's HTTP interface. Keeps trying until Temporal has recorded it.
 *
 * @param {string} id The workflow ID. If it is running already, that workflow is used.
 * @param {{request: object, node: string}} start The request to send again after a crash, and the run's first node.
 */
async function startWorkflow(id, start) {
  const url = `${TEMPORAL_ADDRESS}/api/v1/namespaces/${TEMPORAL_NAMESPACE}/workflows/${encodeURIComponent(id)}`;
  const headers = { "Content-Type": "application/json" };
  const body = JSON.stringify({
    workflowType: { name: "N8nWorkflow" },
    taskQueue: { name: TASK_QUEUE },
    workflowIdConflictPolicy: "WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING",
    input: [start],
  });
  for (;;) {
    try {
      const answer = await fetch(url, { method: "POST", headers, body, signal: AbortSignal.timeout(10_000) });
      if (answer.ok) return;
      log(`Temporal answered ${answer.status}: ${(await answer.text()).slice(0, 300)}`);
    } catch (error) {
      log(`Temporal does not answer (${error.cause?.code || error.message}); the run waits`);
    }
    await pause(2000);
  }
}

/** Wait until n8n takes requests: it needs some seconds to start. */
async function untilReady() {
  const isReady = async () => {
    try {
      return (await fetch(`${N8N_ADDRESS}/healthz/readiness`)).ok;
    } catch {
      return false;
    }
  };
  while (!(await isReady())) await pause(500);
}

/**
 * Send a run's request to n8n again, with what was recorded of it. Does nothing if the run is there.
 *
 * @param {string} id The workflow ID.
 * @param {{request: object, finished: StepResult[]}} recorded The request that started the run, and its finished steps.
 * @throws {Error} If n8n did not take the request.
 */
async function startAgain(id, { request, finished }) {
  await untilReady();
  if (Run.all.has(id)) return;
  new Run(id, finished);
  log(`${id}: running it again, ${finished.length} steps are recorded`);
  const answer = await fetch(N8N_ADDRESS + request.path, {
    method: request.method,
    headers: { "Content-Type": "application/json", [WORKFLOW_HEADER]: id },
    body: request.method === "GET" ? undefined : JSON.stringify(request.body),
  }).catch((error) => ({ ok: false, status: error.cause?.code || error.message }));
  if (answer.ok) return;
  Run.all.delete(id);
  throw new Error(`n8n did not take the request: ${answer.status}`);
}

/**
 * Answer the worker: POST /runs/{id} sends a run again, POST /runs/{id}/steps/{number} runs one step.
 *
 * @param {http.IncomingMessage} request The worker's call.
 * @param {http.ServerResponse} response The answer, always JSON.
 */
async function handle(request, response) {
  const reply = (status, body) => {
    response.writeHead(status, { "Content-Type": "application/json" });
    response.end(JSON.stringify(body));
  };
  try {
    const [, id, number] = request.url.match(/^\/runs\/([^/]+)(?:\/steps\/(\d+))?$/) || [];
    if (!id) return reply(404, { reason: "no such address" });
    let text = "";
    for await (const part of request) text += part;
    const run = Run.all.get(decodeURIComponent(id));
    if (number === undefined) {
      await startAgain(decodeURIComponent(id), JSON.parse(text));
      return reply(200, {});
    }
    return run ? reply(200, await run.ask(Number(number))) : reply(200, { status: "unknown" });
  } catch (error) {
    return reply(503, { reason: error.message });
  }
}

// ------------------------------------------------------------------------------------------------ attaching

/** The parameters of runNode that this file uses, by name. */
const NEEDED_PARAMETERS = ["executionData", "additionalData", "mode"];

/** n8n's object for one run, and the Run that goes with it, or null when the run is left alone. */
const runs = new WeakMap();

/**
 * Read the names of a function's parameters from its source.
 *
 * @param {Function} method Any function that is written in JavaScript.
 * @returns {string[]} The names, in order.
 */
function parameterNames(method) {
  const source = Function.prototype.toString.call(method);
  const list = source.slice(source.indexOf("(") + 1, source.indexOf(")"));
  return list
    .split(",")
    .map((name) => name.split("=")[0].trim())
    .filter(Boolean);
}

/**
 * Find the Run that a call of runNode belongs to. The first call of a run is its trigger, whose input says how the run
 * began: from that, the run is started in Temporal or left alone.
 *
 * @param {object} engine n8n's object for this run.
 * @param {{executionData: object, additionalData: object, mode: string}} call The arguments of runNode, by name.
 * @returns {Promise<Run | null>} Null when the run is left alone.
 * @throws {Error} If a run with the requested workflow ID is going on already.
 */
async function runOf(engine, { executionData, additionalData, mode }) {
  if (runs.has(engine)) return runs.get(engine);
  runs.set(engine, null);
  const request = executionData.data?.main?.[0]?.[0]?.json;
  const requestedId = request?.headers?.[WORKFLOW_HEADER];
  if (mode !== "webhook" || !request?.webhookUrl || requestedId === "none") return null;
  const id = requestedId || `n8n-${additionalData.executionId}`;
  let run = Run.all.get(id);
  if (run?.attached) throw new Error(`${id} is running already`);
  if (!run) {
    run = new Run(id);
    const { node } = executionData;
    const method = node.parameters.httpMethod || "GET";
    const path = new URL(request.webhookUrl).pathname;
    await startWorkflow(id, { request: { method, path, body: request.body }, node: node.name });
    log(`${id}: started in Temporal`);
  }
  run.attached = true;
  runs.set(engine, run);
  return run;
}

/**
 * Put this file in front of the two methods that matter: the one that runs a node, and the one that runs them all.
 * If n8n was updated and a needed parameter is gone, nothing is attached and n8n runs as usual.
 *
 * @param {Function} Engine n8n's class that runs a workflow.
 */
function attach(Engine) {
  const { runNode, processRunExecutionData } = Engine.prototype;
  const names = parameterNames(runNode);
  const missing = NEEDED_PARAMETERS.filter((name) => !names.includes(name));
  if (missing.length) {
    log(`not attached: ${Engine.name}.runNode has no parameter ${missing.join(", ")}. n8n runs as usual.`);
    return;
  }
  Engine.prototype.runNode = async function (...values) {
    const call = Object.fromEntries(names.map((name, index) => [name, values[index]]));
    const run = await runOf(this, call);
    const runOriginal = () => runNode.apply(this, values);
    return run ? run.step(call.executionData.node.name, runOriginal) : runOriginal();
  };
  Engine.prototype.processRunExecutionData = function (...values) {
    const result = processRunExecutionData.apply(this, values);
    result.then(
      (outcome) => runs.get(this)?.end(outcome?.data?.resultData?.error),
      (error) => runs.get(this)?.end(error),
    );
    return result;
  };
  const server = http.createServer(handle);
  server.listen(ATTACH_PORT, "127.0.0.1", () => log(`attached to ${Engine.name}: runNode(${names.join(", ")})`));
  server.unref();
}

/**
 * Recognise n8n's class that runs a workflow by its methods, wherever n8n keeps it.
 *
 * @param {any} value Something that one of n8n's files exports.
 * @returns {boolean} True for a class with both methods.
 */
function isEngine(value) {
  const methods = ["runNode", "processRunExecutionData"];
  return typeof value === "function" && methods.every((name) => typeof value.prototype?.[name] === "function");
}

// Look at every file n8n loads, until one of them exports the class.
const originalLoad = Module._load;
Module._load = function (...request) {
  const exported = originalLoad.apply(this, request);
  if (exported === null || typeof exported !== "object" || Module._load === originalLoad) return exported;
  // Only plain values: reading a getter could load more code too early.
  const values = Object.values(Object.getOwnPropertyDescriptors(exported)).map((property) => property.value);
  const Engine = values.find(isEngine);
  if (Engine) {
    Module._load = originalLoad; // found: stop looking
    attach(Engine);
  }
  return exported;
};
