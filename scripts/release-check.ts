// What the checks of a release share: running commands, staging a version, stopping what a run started.

import { existsSync, mkdirSync, readdirSync, rmSync } from "node:fs";
import { homedir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";

const STOP_GRACE_MS = 5_000;

export type Exec = (
  argv: string[],
  options?: { cwd?: string; env?: Record<string, string>; timeoutMs?: number },
) => Promise<{ code: number; stdout: string; stderr: string }>;

const TIMED_OUT = 124;
export const exec: Exec = async (argv, options = {}) => {
  const child = Bun.spawn(argv, {
    cwd: options.cwd,
    env: { ...process.env, ...options.env },
    stdout: "pipe",
    stderr: "pipe",
  });
  let timedOut = false;
  const timer = options.timeoutMs
    ? setTimeout(() => {
        timedOut = true;
        child.kill("SIGTERM");
        setTimeout(() => child.kill("SIGKILL"), STOP_GRACE_MS).unref();
      }, options.timeoutMs)
    : undefined;
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  clearTimeout(timer);
  return { code: timedOut ? TIMED_OUT : code, stdout, stderr };
};

/** The command's output, thrown rather than returned empty when it fails. */
export async function required(run: Exec, argv: string[], what: string, options?: Parameters<Exec>[1]): Promise<string> {
  const done = await run(argv, options);
  if (done.code !== 0) throw new Error(`${what} failed:\n${tail(`${done.stdout}\n${done.stderr}`, 40)}`);
  return done.stdout;
}

type Version = { core: number[]; pre: string[] };

function parse(version: string): Version {
  const [core, pre] = version.split("-", 2);
  return { core: core.split(".").map(Number), pre: pre ? pre.split(".") : [] };
}

/** semver.org § 11: a prerelease ranks below its release. */
export function compare(a: string, b: string): number {
  const [x, y] = [parse(a), parse(b)];
  for (let i = 0; i < 3; i++) if (x.core[i] !== y.core[i]) return (x.core[i] ?? 0) - (y.core[i] ?? 0);
  if (!x.pre.length || !y.pre.length) return y.pre.length - x.pre.length;
  for (let i = 0; i < Math.max(x.pre.length, y.pre.length); i++) {
    const [p, q] = [x.pre[i], y.pre[i]];
    if (p === undefined || q === undefined) return p === undefined ? -1 : 1;
    if (p === q) continue;
    const [m, n] = [Number(p), Number(q)];
    if (!Number.isNaN(m) && !Number.isNaN(n)) return m - n;
    return p < q ? -1 : 1;
  }
  return 0;
}

export const cell = (text: string) => text.replaceAll("|", "\\|").replaceAll("\n", " ");

/** Holds the upstreams' clones instead of the checkout root under home; a missing one is cloned. */
export const CLONES_VARIABLE = "UNIJI_UPSTREAM_CLONES";

/** `upstream` is `<owner>/<repository>` on GitHub. */
export const cloneOf = (upstream: string, fallback = join(homedir(), "Code", basename(upstream))) => {
  const clones = process.env[CLONES_VARIABLE];
  return clones ? join(resolve(clones), basename(upstream)) : fallback;
};

/** `whole` fetches every file at once, for a clone `git grep` reads: a partial one fetches them one by one. */
export async function ensureClone(run: Exec, upstream: string, clone: string, whole = false): Promise<void> {
  if (existsSync(clone)) return;
  mkdirSync(dirname(clone), { recursive: true });
  const url = `https://github.com/${upstream}.git`;
  const cloned = await run(["git", "clone", "--quiet", ...(whole ? [] : ["--filter=blob:none"]), "--no-checkout", url, clone]);
  if (cloned.code !== 0) throw new Error(`git clone ${url} failed:\n${cloned.stderr}`);
}

export async function checkTags(run: Exec, clone: string, versions: string[]): Promise<void> {
  for (const version of versions) {
    const tag = `v${version}`;
    const found = await run(["git", "-C", clone, "rev-parse", "-q", "--verify", `${tag}^{commit}`]);
    if (found.code !== 0) throw new Error(`${clone} has no tag ${tag}; fetch it or pass another --from`);
  }
}

export const ROOT = dirname(import.meta.dir);

export async function stageFresh(dir: string, install: () => Promise<{ code: number; stderr: string }>, what: string) {
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });
  const installed = await install();
  if (installed.code !== 0) {
    rmSync(dir, { recursive: true, force: true });
    throw new Error(`${what} failed:\n${installed.stderr}`);
  }
}

export async function stageNpm(run: Exec, release: { pkg: string; bin: string; to: string; beside?: string[] }, dir: string): Promise<string> {
  const bin = join(dir, "node_modules/.bin", release.bin);
  if (existsSync(bin)) return bin;
  await stageFresh(
    dir,
    () => run(["npm", "install", "--silent", "--prefix", dir, `${release.pkg}@${release.to}`, ...(release.beside ?? [])]),
    `npm install ${release.pkg}@${release.to}`,
  );
  return bin;
}

export function removeOtherStagings(backendDir: string, ...keep: string[]) {
  for (const entry of readdirSync(backendDir, { withFileTypes: true }))
    if (entry.isDirectory() && !keep.includes(entry.name)) rmSync(join(backendDir, entry.name), { recursive: true, force: true });
}

export type Status = "green" | "red" | "unchecked";

export const tail = (text: string, lines: number) => text.trimEnd().split("\n").slice(-lines).join("\n");

const EXIT: Record<Status, number> = { green: 0, red: 1, unchecked: 2 };
export const exitCode = (status: Status) => EXIT[status];

const cleanups = new Set<() => Promise<void>>();

/** Runs `cleanup` if a signal ends the run first; the returned function says it is no longer needed. */
export function onInterrupt(cleanup: () => Promise<void>): () => void {
  cleanups.add(cleanup);
  return () => cleanups.delete(cleanup);
}

export async function runCleanups(): Promise<void> {
  await Promise.allSettled([...cleanups].map((cleanup) => cleanup()));
}

/** What a run starts sits in process groups of its own, so the terminal's SIGINT never reaches it. */
export function stopOnSignals(): void {
  for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const)
    process.on(signal, () => void runCleanups().finally(() => process.exit(130)));
}
