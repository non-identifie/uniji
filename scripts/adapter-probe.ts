// An adapter's answers to `initialize` and `session/new`, with no model.

import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import type { Adapter, Probe } from "./adapter-check.ts";
import { onInterrupt } from "./release-check.ts";

const REPLY_MS = 60_000;
const STOP_MS = 5_000;
const AUTH_REQUIRED = -32000;
/** Nothing listens there, so a session opens and no request leaves the machine. */
const DEAD_PROVIDER = "http://127.0.0.1:9";

/** Codex offers `request_user_input_async` only to a model whose catalog entry lists it. */
const STUB_CATALOG = {
  models: [
    {
      slug: "stub-model",
      display_name: "Stub",
      base_instructions: "Follow the script.",
      supported_reasoning_levels: [{ effort: "medium", description: "Medium" }],
      shell_type: "unified_exec",
      visibility: "list",
      supported_in_api: true,
      priority: 1,
      support_verbosity: false,
      truncation_policy: { mode: "tokens", limit: 10_000 },
      experimental_supported_tools: ["request_user_input_async"],
    },
  ],
};

/** A home of its own, so neither the installed adapters nor their configuration and sign-in are touched. */
export function scratchEnvironment(adapter: Adapter, home: string, scripted?: string): Record<string, string> {
  const provider = scripted ?? DEAD_PROVIDER;
  const shared = { PATH: process.env.PATH ?? "", HOME: home, TMPDIR: process.env.TMPDIR ?? "/tmp" };
  if (adapter === "claude-agent-acp")
    return {
      ...shared,
      CLAUDE_CONFIG_DIR: join(home, ".claude"),
      ANTHROPIC_BASE_URL: provider,
      ANTHROPIC_API_KEY: "stub",
      CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: "1",
    };
  const codexHome = join(home, ".codex");
  mkdirSync(codexHome, { recursive: true });
  const catalog = join(codexHome, "models.json");
  if (scripted) writeFileSync(catalog, JSON.stringify(STUB_CATALOG));
  writeFileSync(
    join(codexHome, "config.toml"),
    [
      'model = "stub-model"',
      'model_provider = "stub"',
      ...(scripted ? [`model_catalog_json = "${catalog}"`] : []),
      "[model_providers.stub]",
      'name = "Stub"',
      `base_url = "${provider}/v1"`,
      'wire_api = "responses"',
      "request_max_retries = 0",
      "stream_max_retries = 0",
      "",
    ].join("\n"),
  );
  return { ...shared, CODEX_HOME: codexHome };
}

type Reply = { id?: number; result?: any; error?: { code: number; message: string } };

export async function probeAdapter(bin: string, adapter: Adapter, clientCapabilities: unknown): Promise<Probe> {
  const home = realpathSync(mkdtempSync(join(tmpdir(), "uniji-adapter-probe-")));
  const child = Bun.spawn([bin], {
    cwd: home,
    env: scratchEnvironment(adapter, home),
    stdin: "pipe",
    stdout: "pipe",
    stderr: "ignore",
    detached: true,
  });
  let stopping: Promise<void> | undefined;
  const stop = () =>
    (stopping ??= stopGroup(child).then(() => rmSync(home, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 })));
  const settled = onInterrupt(stop);
  const waiting = new Map<number, (reply: Reply) => void>();
  let ended: string | undefined;
  void (async () => {
    let buffer = "";
    for await (const chunk of child.stdout.pipeThrough(new TextDecoderStream())) {
      buffer += chunk;
      for (let end = buffer.indexOf("\n"); end >= 0; end = buffer.indexOf("\n")) {
        const line = buffer.slice(0, end);
        buffer = buffer.slice(end + 1);
        let frame: Reply & { method?: string };
        try {
          frame = JSON.parse(line);
        } catch {
          continue;
        }
        if (frame.method === undefined && frame.id !== undefined) waiting.get(frame.id)?.(frame);
      }
    }
    ended = "the adapter closed its output";
    for (const [id, answer] of waiting) answer({ id, error: { code: 0, message: ended } });
  })();
  const call = (id: number, method: string, params: unknown) =>
    new Promise<Reply>((resolve) => {
      const timer = setTimeout(() => answer({ id, error: { code: 0, message: `no answer in ${REPLY_MS / 1000}s` } }), REPLY_MS);
      const answer = (reply: Reply) => {
        clearTimeout(timer);
        waiting.delete(id);
        resolve(reply);
      };
      waiting.set(id, answer);
      if (ended) return answer({ id, error: { code: 0, message: ended } });
      child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
      child.stdin.flush();
    });
  try {
    const initialized = await call(1, "initialize", { protocolVersion: 1, clientCapabilities });
    if (initialized.error) return { failed: `initialize: ${initialized.error.message}` };
    const opened = await call(2, "session/new", { cwd: home, mcpServers: [] });
    if (opened.error?.code === AUTH_REQUIRED) return { initialize: initialized.result, session: { needsSignIn: true } };
    if (opened.error) return { initialize: initialized.result, session: { failed: `session/new: ${opened.error.message}` } };
    return { initialize: initialized.result, session: { configOptions: opened.result.configOptions ?? [] } };
  } finally {
    await stop();
    settled();
  }
}

export async function stopGroup(child: { pid: number; exited: Promise<number> }): Promise<void> {
  const signal = (name: NodeJS.Signals) => {
    try {
      process.kill(-child.pid, name);
    } catch {}
  };
  signal("SIGTERM");
  await Promise.race([child.exited, Bun.sleep(STOP_MS)]);
  signal("SIGKILL");
  await child.exited;
}
