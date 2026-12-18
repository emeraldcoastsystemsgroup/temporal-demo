/**
 * Puts Temporal around OpenCode's agentic loop, with one hook before each model call and one after it.
 *
 *     OpenCode's loop                          this plugin                 Temporal
 *     ---------------                          -----------                 --------
 *     repeat:
 *       build the context
 *       call the model      http.request  ->   the turn before is over  -> its activity completes
 *                                              hold until told to go    <- the next turn's activity starts
 *                                              read the context, as text
 *       the model answered  http.response ->   an error? hand it over   -> the activity fails; Temporal retries it
 *       run the tools it asked for
 *     until it asks for no more tools
 *
 * The context is read and never changed. A worker asks for a turn with the `run` method below, and the answer comes
 * back when that turn is over. The `context` method gives the text a session has loaded now, for a page to show.
 *
 * A session says which view it is in with its metadata. `temporal: "turn"` (from inside) works as drawn. With
 * `temporal: "post"` (from outside) the loop runs freely, and the answer comes back when the whole reply is ready.
 * Sessions without it are left alone.
 *
 * @author Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
 * @version 1.0.0
 */
import { Plugin } from "@opencode/plugin";
import { Rpc } from "@opencode/plugin/rpc";

/**
 * How a piece of work stands. more: the agent wants another turn. done: it has answered. asks: a person must decide.
 * failed: the model did not answer, and the turn can be tried again. ended: the harness gave up or was stopped.
 */
type Status = "more" | "done" | "asks" | "failed" | "ended";

/** An action that a person has to allow first. */
type Ask = { id: string; action: string; resources: readonly string[] };

/** What a worker gets back: the status, the context the model was sent, and when each call of the model was made. */
type Report = { status: Status; context: string; sent: number[]; error: string; asks: Ask[] };

/** Answers of the model's server after which the same call may work later. */
const RETRYABLE_STATUS = [408, 409, 425, 429, 500, 502, 503, 504, 529];

/**
 * Find the sentence in a server's error.
 *
 * @param response The server's answer. It is used up by this.
 * @returns The status and the reason, for a person to read.
 */
async function refusal(response: Response): Promise<string> {
  let reason = await response.text().catch(() => "");
  try {
    const found = JSON.parse(reason);
    const error = (Array.isArray(found) ? found[0] : found).error;
    reason = String(error.message ?? error);
  } catch {
    // It is not JSON: the text is the reason.
  }
  reason = reason.replace(/\s+/g, " ").trim().slice(0, 300);
  return `the model answered HTTP ${response.status}: ${reason || "no reason given"}`;
}

/** One turn, or one whole reply: what Temporal asked for, and what has happened so far. */
class Work {
  context = "";
  sent: number[] = []; // in milliseconds since 1970
  asks: Ask[] = [];
  running = false;
  report?: Report;
  private allowStart?: () => void;
  private deliver?: (report: Report) => void;
  private startAllowed = new Promise<void>((resolve) => (this.allowStart = resolve));

  /**
   * Take on a piece of work.
   *
   * @param name Its name, the same for every attempt of one activity.
   */
  constructor(readonly name: string) {}

  /**
   * Let the work start, if it has not, and wait for what comes of it. A repeated request, from a retried activity,
   * joins the work already going on.
   *
   * @returns The next report.
   */
  next(): Promise<Report> {
    const report = new Promise<Report>((resolve) => (this.deliver = resolve));
    if (this.asks.length) this.say("asks");
    else if (!this.running) this.allowStart?.();
    return report;
  }

  /** The loop calls this before it goes on: it returns once Temporal has asked for the work. */
  async started() {
    await this.startAllowed;
    this.startAllowed = new Promise<void>((resolve) => (this.allowStart = resolve));
    this.running = true;
  }

  /**
   * Tell the worker how the work stands.
   *
   * @param status Where it stands. Every status but "asks" also ends the turn.
   * @param error What went wrong, if something did.
   */
  say(status: Status, error = "") {
    const report = { status, context: this.context, sent: this.sent, error, asks: this.asks };
    if (status !== "asks") this.running = false;
    if (status !== "asks" && status !== "failed") this.report = report;
    this.deliver?.(report);
    this.deliver = undefined;
  }
}

export default Plugin.define({
  id: "temporal",

  /**
   * Put the hooks around the loop, and offer the two methods a worker calls.
   *
   * @param ctx What OpenCode gives a plugin: sessions, hooks, events and remote calls.
   */
  async setup(ctx) {
    // By session ID:
    const works = new Map<string, Work>(); // the piece of work it is on
    const wakeUps = new Map<string, () => void>(); // how to wake its loop when new work arrives
    const views = new Map<string, unknown>(); // "turn", "post", or undefined when it is left alone
    const loaded = new Map<string, string>(); // its newest context, also while it waits to be sent

    /** Which view a session is in, from its metadata. */
    const viewOf = async (sessionID: any) => {
      if (!views.has(sessionID)) views.set(sessionID, (await ctx.session.get({ sessionID })).metadata?.temporal);
      return views.get(sessionID);
    };

    /** Wait for the next piece of work that Temporal asks a session for. */
    const nextWork = async (sessionID: string) => {
      while (!works.has(sessionID) || works.get(sessionID)!.report)
        await new Promise<void>((resolve) => wakeUps.set(sessionID, resolve));
      const work = works.get(sessionID)!;
      await work.started();
      return work;
    };

    // ---------------------------------------------------------------------------------------- the pre-call hook
    await ctx.session.hook("http.request", async (event) => {
      if (event.kind !== "primary" || !(await viewOf(event.sessionID))) return;
      const context = await event.request.clone().text();
      loaded.set(event.sessionID, context);
      let work = works.get(event.sessionID);
      if ((await viewOf(event.sessionID)) === "turn") {
        if (work?.running) work.say("more");
        work = await nextWork(event.sessionID);
      }
      if (!work) return;
      work.sent.push(Date.now());
      work.context = context;
    });

    // --------------------------------------------------------------------------------------- the post-call hook
    await ctx.session.hook("http.response", async (event) => {
      if (event.kind !== "primary" || (await viewOf(event.sessionID)) !== "turn") return;
      const work = works.get(event.sessionID);
      while (work && RETRYABLE_STATUS.includes(event.response.status)) {
        work.say("failed", await refusal(event.response));
        await work.started();
        work.sent.push(Date.now());
        const { url, method, headers } = event.request;
        event.response = await fetch(url, { method, headers, body: work.context }).catch(
          () => new Response("no answer", { status: 503 }),
        );
      }
    });

    // ------------------------------------------------------------------------- what a worker calls to run a turn
    const Temporal = Rpc.define({
      id: "temporal",
      methods: {
        run: {
          input: {
            type: "object",
            properties: {
              sessionID: { type: "string" },
              name: { type: "string" },
              messageID: { type: "string" },
              text: { type: "string" },
              answered: { type: "array", items: { type: "string" } },
            },
            required: ["sessionID", "name", "messageID", "text", "answered"],
          },
          output: { type: "object" },
        },
        context: {
          input: { type: "object", properties: { sessionID: { type: "string" } }, required: ["sessionID"] },
          output: { type: "object" },
        },
      },
      events: {},
    });
    await ctx.rpc.register(Temporal, {
      run: async ({ sessionID, name, messageID, text, answered }: any) => {
        if (works.get(sessionID)?.name !== name) {
          works.set(sessionID, new Work(name));
          wakeUps.get(sessionID)?.();
        }
        const work = works.get(sessionID)!;
        if (work.report) return work.report;
        work.asks = work.asks.filter((ask) => !answered.includes(ask.id));
        const report = work.next();
        // The same message id every time: OpenCode adds the message once, and wakes the session if it is idle.
        await ctx.session.prompt({ sessionID, id: messageID, text } as any);
        return await report;
      },
      context: async ({ sessionID }: any) => ({ text: loaded.get(sessionID) ?? "" }),
    });

    // ------------------------------------------------------------------------------ how the loop ends, or pauses
    void (async () => {
      for await (const event of ctx.event.subscribe() as AsyncIterable<any>) {
        const work = works.get(event.data?.sessionID);
        if (!work) continue;
        if (event.type === "permission.asked") {
          const { id, action, resources } = event.data;
          work.asks = [...work.asks, { id, action, resources }];
          work.say("asks");
        }
        if (event.type === "session.execution.succeeded") work.say("done");
        if (event.type === "session.execution.failed") work.say("ended", event.data.error?.message ?? "it failed");
        if (event.type === "session.execution.interrupted") work.say("ended", "it was stopped");
      }
    })();
  },
});
