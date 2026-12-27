// A real daemon on a directory of its own, and a client of it, for the scripts that drive one.

import { mkdirSync, mkdtempSync } from "node:fs";
import { join, resolve } from "node:path";

export const ROOT = resolve(import.meta.dir, "..");
export const UNIJI = join(ROOT, "target/debug/uniji");

const READY_MS = 20_000;
const REPLY_MS = 20_000;
const STOP_MS = 10_000;

export type Frame = { at?: number; id?: number; method?: string; params?: Record<string, unknown>; result?: unknown; error?: { message?: string } };

export const message = (error: unknown) => (error instanceof Error ? error.message : String(error));

export async function until<T>(what: string, limitMs: number, read: () => T | undefined): Promise<T> {
  const deadline = Date.now() + limitMs;
  for (;;) {
    const value = read();
    if (value !== undefined) return value;
    if (Date.now() > deadline) throw new Error(`${what} took more than ${limitMs / 1000}s`);
    await Bun.sleep(25);
  }
}

export type Scratch = { dir: string; data: string; env: Record<string, string> };

/** Under /tmp: the daemon's socket path has to fit `sockaddr_un`, which macOS's own temporary directory nearly fills. */
export function scratch(label: string): Scratch {
  const dir = mkdtempSync(`/tmp/uniji-${label}-`);
  const config = join(dir, "config");
  mkdirSync(config);
  const env = { PATH: process.env.PATH ?? "", HOME: dir, XDG_CONFIG_HOME: config, RUST_LOG: "info", NO_COLOR: "1" };
  return { dir, data: join(dir, "data"), env };
}

function uniji(at: Scratch, args: string[]): string {
  const run = Bun.spawnSync([UNIJI, "--data-dir", at.data, ...args], { env: at.env, cwd: at.dir, timeout: READY_MS });
  if (run.exitCode !== 0) throw new Error(`uniji ${args[0]} exited ${run.exitCode}: ${run.stderr.toString().trim()}`);
  return run.stdout.toString();
}

export class Daemon {
  log = "";
  private constructor(readonly at: Scratch, readonly child: Bun.Subprocess<"ignore", "pipe", "pipe">) {
    for (const stream of [child.stdout, child.stderr])
      void (async () => {
        for await (const text of stream.pipeThrough(new TextDecoderStream())) this.log += text;
      })();
  }

  /** `adapter` is `<id>=<command>`. */
  static start(at: Scratch, adapter: string): Daemon {
    const child = Bun.spawn([UNIJI, "--data-dir", at.data, "daemon", "--listen", "127.0.0.1:0", "--agent", adapter], {
      env: at.env,
      cwd: at.dir,
      stdin: "ignore",
      stdout: "pipe",
      stderr: "pipe",
    });
    return new Daemon(at, child);
  }

  port(): Promise<number> {
    return until("the daemon's listener", READY_MS, () => {
      if (this.child.exitCode !== null) throw new Error(`the daemon exited ${this.child.exitCode}:\n${this.log}`);
      const port = this.log.match(/listen=127\.0\.0\.1:(\d+)/)?.[1];
      return port === undefined ? undefined : Number(port);
    });
  }

  /** The adapter's host outlives the daemon, so it is stopped by name. */
  async stop(): Promise<void> {
    this.child.kill("SIGTERM");
    await Promise.race([this.child.exited, Bun.sleep(STOP_MS)]);
    if (this.child.exitCode === null && this.child.signalCode === null) this.child.kill("SIGKILL");
    await this.child.exited;
    uniji(this.at, ["agent-host", "stop"]);
    const left = uniji(this.at, ["agent-host", "list"]).trim();
    if (left !== "No agent host is running.") throw new Error(`an adapter host is still running: ${left}`);
  }
}

export async function pair(at: Scratch, port: number, name: string): Promise<string> {
  const { link } = JSON.parse(uniji(at, ["pair", `ws://127.0.0.1:${port}`, "--json"]));
  const code = new URL(link).searchParams.get("code");
  const traded = await fetch(`http://127.0.0.1:${port}/pair`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ code, name }),
    signal: AbortSignal.timeout(REPLY_MS),
  });
  if (!traded.ok) throw new Error(`/pair answered ${traded.status}`);
  return (await traded.json()).token;
}

export class Client {
  frames: Frame[] = [];
  private nextId = 0;
  private closed: string | undefined;

  private constructor(private socket: WebSocket) {
    socket.addEventListener("message", (event) => this.frames.push({ ...JSON.parse(String(event.data)), at: Date.now() }));
    socket.addEventListener("close", (event) => (this.closed = `the connection closed (${event.code})`));
  }

  static async connect(address: string, token: string): Promise<Client> {
    // Bun's WebSocket takes headers, which the DOM type it shares a name with does not.
    const socket = new WebSocket(address, { headers: { Authorization: `Bearer ${token}` } } as never);
    const client = new Client(socket);
    await until("the WebSocket", READY_MS, () => {
      client.failIfClosed();
      return socket.readyState === WebSocket.OPEN ? true : undefined;
    });
    return client;
  }

  failIfClosed(): void {
    if (this.closed !== undefined) throw new Error(this.closed);
  }

  async call(method: string, params: unknown): Promise<any> {
    const id = ++this.nextId;
    this.socket.send(JSON.stringify({ jsonrpc: "2.0", id, method, params }));
    const reply = await until(method, REPLY_MS, () => {
      this.failIfClosed();
      return this.frames.find((frame) => frame.id === id && frame.method === undefined);
    });
    if (reply.error) throw new Error(`${method}: ${reply.error.message}`);
    return reply.result;
  }

  async initialize(name: string): Promise<any> {
    return this.call("initialize", {
      protocolVersion: 2,
      info: { name, version: "0" },
      capabilities: {},
      _meta: { "sh.uniji/initialize": { profile: "client", version: "0.1.0" } },
    });
  }

  close(): void {
    this.socket.close();
  }
}

