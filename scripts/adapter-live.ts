// A scripted turn through the real daemon and a staged adapter.

import { existsSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import { type Adapter, type Reading, liveCases } from "./adapter-check.ts";
import { scratchEnvironment } from "./adapter-probe.ts";
import { exec, onInterrupt, tail } from "./release-check.ts";
import { Client, Daemon, type Frame, ROOT, message, pair, scratch } from "./scratch-daemon.ts";
import { ANSWER, PROBE_FILE, type Seen, type Step, type StubModel, promptFor, startStubModel } from "./stub-model.ts";

/** Requests to the scripted model. A run makes about twenty; past this it is looping. */
const REQUEST_BUDGET = 80;
/** An unprompted turn that says nothing ends after the daemon's 30s quiet window. */
const SETTLE_MS = 90_000;
const BUILD_BUDGET_MS = 20 * 60_000;

/** The mode in which the adapter asks before the write the script makes. */
const ASKING_MODE: Record<Adapter, string> = { "claude-agent-acp": "default", "codex-acp": "workspace-write" };

type Update = {
  sessionUpdate?: string;
  toolCallId?: string;
  name?: string;
  status?: string;
  capabilities?: { cancel?: unknown } | null;
  state?: string;
  stopReason?: string;
  content?: unknown;
};
type Row = { name?: string; statuses: string[]; cancellable: boolean; endedAfterTurn: boolean };

const updateOf = (frame: Frame): Update => (frame.method === "session/update" ? ((frame.params?.update ?? {}) as Update) : {});

/** A step's tool rows, and whether each reached its last status after the prompt's turn ended. */
export function readRows(frames: Frame[]): Map<string, Row> {
  const rows = new Map<string, Row>();
  let turnEnded = false;
  for (const frame of frames) {
    const update = updateOf(frame);
    if (update.sessionUpdate === "_sh.uniji/turn_end") turnEnded = true;
    if (update.sessionUpdate !== "tool_call_update" || !update.toolCallId) continue;
    const row = rows.get(update.toolCallId) ?? { statuses: [], cancellable: false, endedAfterTurn: false };
    row.name ??= update.name;
    if (update.status) {
      row.statuses.push(update.status);
      row.endedAfterTurn = turnEnded;
    }
    if (update.capabilities?.cancel) row.cancellable = true;
    rows.set(update.toolCallId, row);
  }
  return rows;
}

const turnEnd = (frames: Frame[]) => frames.map(updateOf).find((update) => update.sessionUpdate === "_sh.uniji/turn_end")?.stopReason;

export function backgroundCounts(frames: Frame[]): number[] {
  return frames
    .filter((frame) => frame.method === "_sh.uniji/session/changed")
    .map((frame) => {
      const session = frame.params?.session as { _meta?: { "sh.uniji/session"?: { background?: number | null } } } | undefined;
      return session?._meta?.["sh.uniji/session"]?.background ?? 0;
    });
}

type Judged = { ok: boolean; detail: string };
const all = (checks: [boolean, string][]): Judged => {
  const missing = checks.filter(([ok]) => !ok).map(([, what]) => what);
  return { ok: missing.length === 0, detail: missing.length ? `missing: ${missing.join("; ")}` : checks.map(([, what]) => what).join("; ") };
};
const ended = (frames: Frame[]): [boolean, string] => [turnEnd(frames) === "end_turn", "the turn ended end_turn"];
const last = (row: Row) => row.statuses.at(-1);

export function judgeTool(frames: Frame[]): Judged {
  return all([[[...readRows(frames).values()].some((row) => last(row) === "completed"), "a tool row completed"], ended(frames)]);
}

export function judgePermission(frames: Frame[], fileWritten: boolean): Judged {
  const asked = frames.filter((frame) => frame.method === "_sh.uniji/permission/requested").length;
  const resolved = frames.filter((frame) => frame.method === "_sh.uniji/permission/resolved").length;
  return all([
    [asked === 1 && resolved === 1, "one permission asked and answered"],
    [fileWritten, "the allowed write happened"],
    ended(frames),
  ]);
}

export function judgeBackground(frames: Frame[]): Judged {
  const rows = [...readRows(frames).values()];
  const counts = backgroundCounts(frames);
  return all([
    [rows.some((row) => row.endedAfterTurn && last(row) === "completed"), "a row completed after its turn ended"],
    [rows.some((row) => row.cancellable), "the row could be stopped"],
    [counts.some((count) => count > 0), "the session counted background work"],
    [counts.at(-1) === 0, "and counted none at the end"],
    ended(frames),
  ]);
}

export function judgeSubagent(frames: Frame[], seen: Seen[]): Judged {
  return all([
    [seen.some((request) => request.step === "child"), "the sub-agent reached the model"],
    [[...readRows(frames).values()].some((row) => last(row) === "completed"), "its row completed"],
    ended(frames),
  ]);
}

/** Read off what the forked session sent the model, the only place the cut shows whole. */
export function judgeFork(frames: Frame[], seen: Seen[]): Judged {
  return all([...cutBeforePermission(seen, "fork"), ended(frames)]);
}

export function judgeRewind(frames: Frame[], seen: Seen[]): Judged {
  return all([...cutBeforePermission(seen, "session"), ended(frames)]);
}

function cutBeforePermission(seen: Seen[], what: string): [boolean, string][] {
  const after = seen.filter((request) => request.step === "after");
  // A request without tools titles the session, from its prompt alone.
  const first = after.find((request) => request.hasTools);
  return [
    [first?.steps.join() === "tool,after", `the ${what}'s first request carried the history before the cut`],
    [after.length > 0 && after.every((request) => request.steps.every((step) => step === "tool" || step === "after")), "and none carried anything from after it"],
  ];
}

/** The form has to be read as open after the turn's end, and the model has to be sent what was picked in it. */
export function judgeAsyncQuestion(frames: Frame[], seen: Seen[]): Judged {
  const at = (is: (frame: Frame) => boolean) => frames.findIndex(is);
  const end = at((frame) => updateOf(frame).sessionUpdate === "_sh.uniji/turn_end");
  const resolved = frames.filter((frame) => frame.method === "_sh.uniji/elicitation/resolved");
  const action = (resolved[0]?.params?.response as { action?: string } | undefined)?.action;
  return all([
    [at((frame) => frame.method === "_sh.uniji/elicitation/requested") >= 0, "a question was asked"],
    [end >= 0 && resolved.length === 1 && frames.indexOf(resolved[0]!) > end, "it stayed open past its turn's end"],
    [action === "accept", "the answer was accepted"],
    [seen.some((request) => request.step === "answered"), "and reached the model"],
    ended(frames),
  ]);
}

export function judgeStop(frames: Frame[], stoppedCall: string | undefined): Judged {
  const statuses = (stoppedCall === undefined ? undefined : readRows(frames).get(stoppedCall))?.statuses ?? [];
  const later = statuses.slice(statuses.indexOf("cancelled") + 1);
  const judged = all([
    [statuses.includes("cancelled"), "the row stopped through the adapter was cancelled"],
    [backgroundCounts(frames).at(-1) === 0, "and the session counts no background work"],
    ended(frames),
  ]);
  return later.length && judged.ok ? { ...judged, detail: `${judged.detail}; the row then read ${later.join(", ")}` } : judged;
}

const settled = (frames: Frame[]) => {
  const state = frames.map(updateOf).findLast((update) => update.sessionUpdate === "state_update")?.state;
  return state === "idle" && (backgroundCounts(frames).at(-1) ?? 0) === 0;
};

type Asked = { permissionId: string; options: { optionId: string; kind: string }[] };

class Turn {
  private answered = new Set<string>();
  private constructor(
    private client: Client,
    private sessionId: string,
    private from: number,
  ) {}

  static async prompt(client: Client, sessionId: string, step: Step): Promise<Turn> {
    const turn = new Turn(client, sessionId, client.frames.length);
    await client.call("session/prompt", { sessionId, prompt: [{ type: "text", text: promptFor(step) }] });
    return turn;
  }

  frames(): Frame[] {
    return this.client.frames.slice(this.from).filter(({ params }) => {
      const session = params?.session as { sessionId?: string } | undefined;
      return (params?.sessionId ?? session?.sessionId) === this.sessionId;
    });
  }

  private async answerAsks(): Promise<void> {
    const asks = this.frames()
      .filter((frame) => frame.method === "_sh.uniji/permission/requested")
      .map((frame) => frame.params as unknown as Asked);
    for (const { permissionId, options } of asks) {
      if (this.answered.has(permissionId)) continue;
      this.answered.add(permissionId);
      const optionId = options.find((option) => option.kind === "allow_once")?.optionId;
      if (!optionId) throw new Error("the permission offers no allow_once");
      await this.client.call("_sh.uniji/permission/respond", { permissionId, outcome: { outcome: "selected", optionId } });
    }
  }

  /** Until the turn ended and, after it, the session is idle with no background work for `quietMs`. */
  async settle(quietMs: number): Promise<Frame[]> {
    const deadline = Date.now() + SETTLE_MS;
    let quietSince: number | undefined;
    while (Date.now() < deadline) {
      this.client.failIfClosed();
      await this.answerAsks();
      const frames = this.frames();
      if (turnEnd(frames) === undefined || !settled(frames)) quietSince = undefined;
      else if (Date.now() - (quietSince ??= Date.now()) >= quietMs) return frames;
      await Bun.sleep(50);
    }
    throw new Error(`the session was not idle with no background work ${SETTLE_MS / 1000}s after its prompt`);
  }

  /** Answers the question the turn asked, once that turn has ended, and waits for `reached`. */
  async answerLate(reached: () => boolean): Promise<void> {
    await this.until("the turn asked no question before it ended", (frames) => turnEnd(frames) !== undefined && this.question() !== undefined);
    await this.client.call("_sh.uniji/elicitation/respond", {
      elicitationId: this.question(),
      response: { action: "accept", content: { question_0: ANSWER } },
    });
    await this.until("the answer never reached the model", reached);
  }

  private question(): string | undefined {
    return this.frames().find((frame) => frame.method === "_sh.uniji/elicitation/requested")?.params?.elicitationId as string | undefined;
  }

  private async until(failure: string, holds: (frames: Frame[]) => boolean): Promise<void> {
    const deadline = Date.now() + SETTLE_MS;
    while (!holds(this.frames())) {
      this.client.failIfClosed();
      if (Date.now() >= deadline) throw new Error(failure);
      await Bun.sleep(50);
    }
  }

  /** Stops the first task the adapter offers to stop, and returns its call. */
  async stopTask(): Promise<string> {
    const deadline = Date.now() + SETTLE_MS;
    while (Date.now() < deadline) {
      this.client.failIfClosed();
      const frames = this.frames();
      const offered = [...readRows(frames)].find(([, row]) => row.cancellable)?.[0];
      if (offered && turnEnd(frames) !== undefined) {
        await this.client.call("tool_call/cancel", { sessionId: this.sessionId, toolCallId: offered });
        return offered;
      }
      await Bun.sleep(50);
    }
    throw new Error("no row offered to be stopped");
  }
}

type Run = { adapter: Adapter; client: Client; sessionId: string; workspace: string; stub: StubModel; readings: Reading[] };

async function record(readings: Reading[], name: string, judge: () => Promise<Judged>): Promise<void> {
  try {
    readings.push({ case: name, ...(await judge()) });
  } catch (error) {
    readings.push({ case: name, ok: false, detail: message(error) });
  }
}

/** Long enough for a background task's own wake-up turn to begin. */
const WAKE_MS = 3_000;

async function play({ adapter, client, sessionId, workspace, stub, readings }: Run): Promise<void> {
  const step = async (name: Step, quietMs = 0) => (await Turn.prompt(client, sessionId, name)).settle(quietMs);
  await record(readings, "tool", async () => judgeTool(await step("tool")));
  await record(readings, "permission", async () =>
    judgePermission(await step("permission"), existsSync(join(workspace, PROBE_FILE))),
  );
  await record(readings, "background", async () => judgeBackground(await step("background", WAKE_MS)));
  await record(readings, "stop", async () => {
    const turn = await Turn.prompt(client, sessionId, "stop");
    const stopped = await turn.stopTask();
    return judgeStop(await turn.settle(WAKE_MS), stopped);
  });
  await record(readings, "subagent", async () => judgeSubagent(await step("subagent", WAKE_MS), stub.seen));
  await record(readings, "fork", async () => {
    const { cut } = await beforePermission(client, sessionId);
    const forked = await client.call("session/fork", {
      sessionId,
      _meta: { "sh.uniji/sessionFork": { messageId: cut.messageId, history: "verbatim" } },
    });
    await client.call("_sh.uniji/session/open", { sessionId: forked.sessionId });
    const turn = await Turn.prompt(client, forked.sessionId, "after");
    return judgeFork(await turn.settle(0), stub.seen);
  });
  await record(readings, "rewind", async () => {
    const { cursor } = await beforePermission(client, sessionId);
    if (!cursor?.capabilities?.rewind) throw new Error("no cursor before the prompt takes a rewind");
    const asked = stub.seen.length;
    await client.call("session/rewind", { sessionId, cursorId: cursor.cursorId });
    const turn = await Turn.prompt(client, sessionId, "after");
    return judgeRewind(await turn.settle(0), stub.seen.slice(asked));
  });
  if (!liveCases(adapter).includes("async-question")) return;
  await record(readings, "async-question", async () => {
    const turn = await Turn.prompt(client, sessionId, "question");
    await turn.answerLate(() => stub.seen.some((request) => request.step === "answered"));
    return judgeAsyncQuestion(await turn.settle(WAKE_MS), stub.seen);
  });
}

type Body = Update & { messageId?: string; content?: { text?: string }[] };
type Cursor = { cursorId: string; capabilities?: { rewind?: unknown }; anchor?: { messageId?: string } };

/** The `permission` prompt, and the cursor the daemon names before it. */
async function beforePermission(client: Client, sessionId: string): Promise<{ cut: Body; cursor: Cursor | undefined }> {
  const { transcript, cursors = [] } = await client.call("_sh.uniji/session/open", { sessionId });
  const cut = transcript
    .map((entry: { body?: Body }) => entry.body ?? entry)
    .find((body: Body) => body.sessionUpdate === "user_message" && body.content?.[0]?.text === promptFor("permission"));
  if (!cut) throw new Error("the transcript holds no prompt to cut before");
  return { cut, cursor: cursors.find((each: Cursor) => each.anchor?.messageId === cut.messageId) };
}

const command = (bin: string, env: Record<string, string>) =>
  ["/usr/bin/env", ...Object.entries(env).map(([name, value]) => `${name}=${value}`), bin].join(" ");

export async function liveTurn(bin: string, adapter: Adapter, outDir: string): Promise<Reading[]> {
  const built = await exec(["cargo", "build", "--quiet", "-p", "uniji", "--bin", "uniji"], { cwd: ROOT, timeoutMs: BUILD_BUDGET_MS });
  if (built.code !== 0) throw new Error(`building uniji failed:\n${tail(built.stderr, 40)}`);

  const at = scratch("adapter-live");
  const workspace = join(at.dir, "workspace");
  mkdirSync(workspace);
  const stub = startStubModel(adapter, workspace, REQUEST_BUDGET);
  const { PATH: _path, HOME: _home, TMPDIR: _tmp, ...env } = scratchEnvironment(adapter, at.dir, stub.url);
  const daemon = Daemon.start(at, `probe=${command(bin, env)}`);
  const readings: Reading[] = [];
  let client: Client | undefined;
  let stopping: Promise<void> | undefined;
  const stop = () =>
    (stopping ??= (async () => {
      client?.close();
      await daemon.stop();
      stub.stop();
      rmSync(at.dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
    })());
  const settled = onInterrupt(stop);

  try {
    const port = await daemon.port();
    client = await Client.connect(`ws://127.0.0.1:${port}/`, await pair(at, port, "adapter-check"));
    await client.initialize("adapter-check");
    const opened = await client.call("session/new", { cwd: workspace });
    const { sessionId } = opened;
    await client.call("_sh.uniji/session/open", { sessionId });
    const mode = opened.configOptions?.find((option: { category?: string }) => option.category === "mode");
    if (!mode) throw new Error("the session declares no mode");
    await client.call("session/set_config_option", { sessionId, configId: mode.configId, type: "id", value: ASKING_MODE[adapter] });
    await play({ adapter, client, sessionId, workspace, stub, readings });
    if (stub.overBudget()) readings.push({ case: "budget", ok: false, detail: `more than ${REQUEST_BUDGET} model requests` });
  } catch (error) {
    readings.push({ case: "run", ok: false, detail: `${message(error)}\n${tail(daemon.log, 10)}` });
  } finally {
    try {
      await stop();
    } catch (error) {
      readings.push({ case: "teardown", ok: false, detail: `${message(error)}; ${at.dir} is left` });
    }
    settled();
    await record(readings, "frames", async () => {
      const frames = (client?.frames ?? []).map((frame) => `${JSON.stringify(frame)}\n`);
      writeFileSync(join(outDir, `${adapter}-live.jsonl`), frames.join(""));
      return { ok: true, detail: `${frames.length} kept` };
    });
  }
  return readings;
}
