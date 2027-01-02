// Does a translator still work against a backend's release, and what changed on the wire?

import { existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";

import { type Adapter, checkAdapter, configuredBaseline, isAdapter } from "./adapter-check.ts";
import { acceptReport, installed, supported, today } from "./backend-versions.ts";
import { type Dashboard, type Live, liveOk, liveSection, liveVerdict, parseLive, resolveDashboard } from "./hermes-live.ts";
import { runOpenUsageCheck } from "./openusage-check.ts";
import { orcaNotes, orcaWire, stageApp } from "./orca-check.ts";
import {
  type Exec,
  ROOT,
  type Status,
  cell,
  checkTags,
  cloneOf,
  compare,
  ensureClone,
  exec,
  exitCode,
  onInterrupt,
  removeOtherStagings,
  required,
  stageFresh,
  stageNpm,
  stopOnSignals,
  tail,
} from "./release-check.ts";
import { newestServer, notesUrl, stageServer } from "./vscode-server.ts";

export const CASES = ["initialize", "list", "create", "prompt", "permission", "reopen"] as const;

export type Backend = "paseo" | "hydra" | "hermes" | "opencode" | "orca" | "hydra-ahp" | "vscode-ahp";

type Spec = {
  /** The upstream on GitHub, whose clone the diff and the notes read; a backend without one has neither. */
  upstream?: string;
  /** The backend's own git install: the clone unless a clones directory is named, and never cloned into. */
  install?: string;
  /** The installed CLI, whose version is the default baseline. */
  bin: string;
  /** The npm package a live probe stages; a backend with neither this nor `release` replays its tape instead. */
  npm?: string;
  /** A package its probe runs it under, staged with it at the version that backend supports. */
  beside?: { npm: string; bin: string; backend: Backend };
  /** Staged from VS Code's update service. */
  vscodeServer?: boolean;
  /** The GitHub release whose `<bin>-<os>-<arch>` archive holds the binary, for a live probe with no npm package. */
  release?: string;
  /** Staged from Orca's GitHub release of its desktop app, whose CLI serves headless. */
  macApp?: boolean;
  /** A report section read from the clone at both tags, and the paths the protocol diff reads instead of `surface`. */
  wire?: (run: Exec, clone: string, from: string, to: string) => Promise<{ section: string; surface: string[] }>;
  /** The release notes, when a commit log between two tags is not what to read. */
  notes?: (run: Exec, clone: string, from: string, to: string) => Promise<string>;
  crate: string;
  /** The probe's module in the crate's `integration` test binary. */
  module: string;
  test: string;
  features: string[];
  surface: string[];
  exclude: string[];
  /** The probe's cases, when it runs a scenario of its own rather than the shared one. */
  cases?: string[];
  /** What the cases leave out, said in the report. */
  notCovered?: string;
  /** Cases only this backend's probe runs, after the shared ones. */
  extra: string[];
  /** The ignored test that reads the running backend, beside the replay. */
  live?: string;
};

export const BACKENDS: Record<Backend, Spec> = {
  paseo: {
    upstream: "getpaseo/paseo",
    bin: "paseo",
    npm: "@getpaseo/cli",
    crate: "uniji-probe",
    module: "paseo_upgrade_probe",
    test: "paseo_upgrade_probe",
    features: [],
    surface: ["packages/protocol/src"],
    exclude: ["**/*.test.ts", "packages/protocol/src/generated/**"],
    extra: [],
  },
  hydra: {
    upstream: "smagnuso/hydra-acp",
    bin: "hydra-acp",
    npm: "@hydra-acp/cli",
    crate: "uniji-probe",
    module: "hydra_upgrade_probe",
    test: "hydra_upgrade_probe",
    features: [],
    surface: ["PROTOCOL.md", "src/acp", "src/types"],
    exclude: ["**/*.test.ts", "**/__tests__/**"],
    extra: ["missing-cwd"],
  },
  hermes: {
    upstream: "NousResearch/hermes-agent",
    install: join(homedir(), ".hermes/hermes-agent"),
    bin: "hermes",
    crate: "uniji-probe",
    module: "hermes_upgrade_probe",
    test: "hermes_upgrade_probe",
    features: [],
    surface: [
      "apps/shared/src/gateway-contract.openrpc.json",
      "tui_gateway/contracts",
      "hermes_cli/dashboard_auth",
      "hermes_cli/web_routers/sessions.py",
    ],
    exclude: ["**/test_*.py", "**/tests/**"],
    cases: ["initialize", "list", "create", "prompt", "reopen"],
    extra: [],
    live: "hermes_live_probe",
  },
  opencode: {
    upstream: "anomalyco/opencode",
    bin: "opencode",
    release: "anomalyco/opencode",
    crate: "uniji-probe",
    module: "opencode_upgrade_probe",
    test: "opencode_upgrade_probe",
    features: [],
    surface: ["packages/protocol", "packages/server"],
    exclude: ["**/test/**", "**/*.test.ts", "**/sst-env.d.ts"],
    extra: ["pin"],
  },
  orca: {
    upstream: "stablyai/orca",
    bin: "orca",
    macApp: true,
    crate: "uniji-orca",
    module: "upgrade_probe",
    test: "upgrade_probe",
    features: ["testing"],
    surface: [],
    exclude: [],
    extra: ["cancel"],
    wire: orcaWire,
    notes: orcaNotes,
  },
  "hydra-ahp": {
    upstream: "smagnuso/hydra-ahp",
    bin: "hydra-ahp",
    npm: "@hydra-acp/ahp",
    beside: { npm: "@hydra-acp/cli", bin: "hydra-acp", backend: "hydra" },
    crate: "uniji-probe",
    module: "ahp_upgrade_probe",
    test: "hydra_ahp_upgrade_probe",
    features: [],
    surface: ["README.md", "src/protocol", "src/bridge"],
    exclude: ["**/*.test.ts", "src/protocol/fake-backend.ts"],
    extra: [],
  },
  "vscode-ahp": {
    bin: "code",
    vscodeServer: true,
    crate: "uniji-probe",
    module: "ahp_upgrade_probe",
    test: "vscode_ahp_upgrade_probe",
    features: [],
    surface: [],
    exclude: [],
    cases: ["initialize", "list", "registry"],
    notCovered: "turns, since each of the host's agents needs a sign-in or a download",
    extra: [],
  },
};

export const cloneFor = (spec: Spec): string | undefined => spec.upstream && cloneOf(spec.upstream, spec.install);

/** The clone, fetched, and cloned first when it is missing. */
async function readyClone(run: Exec, spec: Spec): Promise<string | undefined> {
  const clone = cloneFor(spec);
  if (!spec.upstream || !clone) return undefined;
  if (clone !== spec.install) await ensureClone(run, spec.upstream, clone, spec.wire !== undefined);
  await run(["git", "-C", clone, "fetch", "--quiet", "--tags"]);
  return clone;
}

/** Whether a check stages the release; otherwise it replays tapes, which read the same for every version. */
export const isLive = (spec: Spec | undefined) =>
  spec !== undefined &&
  (spec.npm !== undefined || spec.release !== undefined || spec.vscodeServer === true || spec.macApp === true);

const casesOf = (spec: Spec | undefined) => spec?.cases ?? [...CASES, ...(spec?.extra ?? [])];

const STOP_GRACE_MS = 5_000;
/** A cold build of a translator's tests plus one probe run. */
const PROBE_BUDGET_MS = 20 * 60_000;

const alive = (pgid: number) => {
  try {
    process.kill(-pgid, 0);
    return true;
  } catch {
    return false;
  }
};

/** Stops the processes recorded as `{"pid": n}` files under the directories a probe listed. */
function stopRecordedHosts(hostsFile: string): void {
  if (!existsSync(hostsFile)) return;
  const dirs = readFileSync(hostsFile, "utf8").split("\n").filter(Boolean);
  rmSync(hostsFile, { force: true });
  for (const dir of dirs) {
    if (!existsSync(dir)) continue;
    for (const name of readdirSync(dir).filter((file) => file.endsWith(".pid"))) {
      let pid: unknown;
      try {
        pid = JSON.parse(readFileSync(join(dir, name), "utf8")).pid;
      } catch {
        continue;
      }
      if (!Number.isInteger(pid) || (pid as number) <= 1) continue;
      try {
        process.kill(pid as number, "SIGTERM");
      } catch {}
    }
  }
}

/** Stops the daemon group a probe recorded and did not get to stop itself. */
export async function stopLeftover(pgidFile: string): Promise<void> {
  stopRecordedHosts(`${pgidFile}.hosts`);
  if (!existsSync(pgidFile)) return;
  const pgid = Number(readFileSync(pgidFile, "utf8").trim());
  rmSync(pgidFile, { force: true });
  if (!Number.isInteger(pgid) || pgid <= 1 || !alive(pgid)) return;
  process.kill(-pgid, "SIGTERM");
  const deadline = Date.now() + STOP_GRACE_MS;
  while (alive(pgid) && Date.now() < deadline) await Bun.sleep(100);
  if (alive(pgid)) process.kill(-pgid, "SIGKILL");
}

export function newestTag(distTags: Record<string, string>): string {
  const versions = Object.values(distTags);
  if (!versions.length) throw new Error("the registry lists no dist-tags");
  return versions.reduce((newest, v) => (compare(v, newest) > 0 ? v : newest));
}

const releaseVersions = (tags: string[]) =>
  tags
    .map((tag) => tag.trim().match(/^v(\d+\.\d+\.\d+)$/)?.[1])
    // Hermes' older calendar tags (`v2026.9.24`) would outrank every semver release.
    .filter((version): version is string => version !== undefined && Number(version.split(".")[0]) < 1000);

export function newestReleaseTag(tags: string[]): string {
  const releases = releaseVersions(tags);
  if (!releases.length) throw new Error("the clone holds no vX.Y.Z release tag");
  return releases.reduce((newest, v) => (compare(v, newest) > 0 ? v : newest));
}

export type Readings = Map<string, { ok: boolean; detail: string }>;

export function parseReadings(jsonl: string): Readings {
  const readings: Readings = new Map();
  for (const line of jsonl.split("\n")) {
    if (!line.trim()) continue;
    const { case: name, ok, detail } = JSON.parse(line);
    readings.set(name, { ok: ok === true, detail: String(detail ?? "") });
  }
  return readings;
}

export function assembleReport(input: {
  backend: string;
  from: string;
  to: string;
  readings: Readings;
  diff: string;
  /** A backend's own reading of the wire at both versions, before the diff. */
  wire?: string;
  notes: string;
  /** The probe's output when it recorded no reading at all. */
  unchecked?: string;
  live?: Live;
}): { markdown: string; ok: boolean } {
  const spec = BACKENDS[input.backend as Backend];
  const cases = casesOf(spec);
  const [probe, mode] = spec && !isLive(spec) ? ["Tape replay", "replay"] : ["Live probe", "live"];
  const rows = cases.map((name) => {
    const reading = input.readings.get(name);
    if (!reading) return { ok: false, row: `| ${name} | ❌ absent | |` };
    return { ok: reading.ok, row: `| ${name} | ${reading.ok ? "✅" : "❌"} | ${cell(reading.detail)} |` };
  });
  const replayOk = input.unchecked === undefined && rows.every((r) => r.ok);
  const ok = replayOk && liveOk(input.live);
  const replayVerdict =
    input.unchecked !== undefined ? "⚠️ not checked" : replayOk ? `✅ ${mode} green` : `❌ ${mode} red`;
  const marker = input.unchecked !== undefined ? "⚠️" : ok ? "✅" : "❌";
  const replayWord = input.unchecked !== undefined ? "not checked" : replayOk ? "green" : "red";
  const verdict = input.live ? `${marker} ${mode} ${replayWord} · ${liveVerdict(input.live)}` : replayVerdict;
  const probeOutput =
    input.unchecked === undefined
      ? []
      : ["## Probe output", "", "```text", input.unchecked.trimEnd() || "(none)", "```", ""];
  const markdown = [
    `# ${input.backend} ${input.from} → ${input.to}   ${verdict}`,
    "",
    `## ${probe}`,
    "",
    "| Case | Result | Detail |",
    "| --- | --- | --- |",
    ...rows.map((r) => r.row),
    "",
    ...(spec?.notCovered ? [`Not covered: ${spec.notCovered}.`, ""] : []),
    ...probeOutput,
    ...(input.live ? liveSection(input.live) : []),
    ...(input.wire ? [input.wire] : []),
    "## Protocol diff",
    "",
    "```diff",
    input.diff.trimEnd() || "(no change)",
    "```",
    "",
    "## Release notes",
    "",
    input.notes.trimEnd() || "(none)",
    "",
  ].join("\n");
  return { markdown, ok };
}

async function releaseNotes(run: Exec, backend: Backend, from: string, to: string): Promise<string> {
  const { notes } = BACKENDS[backend];
  const clone = cloneFor(BACKENDS[backend]);
  if (!clone) return notesUrl(to);
  if (notes) return notes(run, clone, from, to);
  if (backend !== "paseo") {
    return required(run, ["git", "-C", clone, "log", "--oneline", `v${from}..v${to}`], "git log");
  }
  const changelog = await required(run, ["git", "-C", clone, "show", `v${to}:CHANGELOG.md`], `the changelog of v${to}`);
  const start = changelog.indexOf(`## ${to}`);
  if (start < 0) return "";
  const next = changelog.indexOf("\n## ", start + 1);
  return changelog.slice(start, next < 0 ? undefined : next);
}

const ARCHES: Record<string, string> = { arm64: "arm64", x64: "x64" };
const SYSTEMS: Record<string, { extension: string; extract: (archive: string, dir: string) => string[] }> = {
  darwin: { extension: "zip", extract: (archive, dir) => ["unzip", "-q", "-o", archive, "-d", dir] },
  linux: { extension: "tar.gz", extract: (archive, dir) => ["tar", "-xzf", archive, "-C", dir] },
};

export function releaseAsset(bin: string, platform: string, arch: string): { name: string; extract: (dir: string) => string[] } {
  const system = SYSTEMS[platform];
  const cpu = ARCHES[arch];
  if (!system || !cpu) throw new Error(`no ${bin} release archive is known for ${platform}/${arch}`);
  const name = `${bin}-${platform}-${cpu}.${system.extension}`;
  return { name, extract: (dir) => system.extract(join(dir, name), dir) };
}

async function stageRelease(run: Exec, release: { repo: string; bin: string; to: string }, dir: string): Promise<string> {
  const bin = join(dir, release.bin);
  if (existsSync(bin)) return bin;
  const asset = releaseAsset(release.bin, process.platform, process.arch);
  const url = `https://github.com/${release.repo}/releases/download/v${release.to}/${asset.name}`;
  await stageFresh(
    dir,
    async () => {
      const downloaded = await run(["curl", "-fsSL", "--retry", "3", "-o", join(dir, asset.name), url]);
      return downloaded.code === 0 ? run(asset.extract(dir)) : downloaded;
    },
    `downloading ${url}`,
  );
  return bin;
}

async function stage(run: Exec, spec: Spec, to: string, dir: string, beside?: string): Promise<string | undefined> {
  if (spec.npm) return stageNpm(run, { pkg: spec.npm, bin: spec.bin, to, beside: spec.beside && [`${spec.beside.npm}@${beside}`] }, dir);
  if (spec.vscodeServer) return stageServer(run, to, dir);
  if (spec.release) return stageRelease(run, { repo: spec.release, bin: spec.bin, to }, dir);
  if (spec.macApp) return stageApp(run, to, dir);
  return undefined;
}

const probeCommand = (spec: Spec, test: string) => [
  "cargo", "test", "-p", spec.crate,
  ...(spec.features.length ? ["--features", spec.features.join(",")] : []),
  "--test", "integration", "--", "--ignored", "--exact", `${spec.module}::${test}`,
];

async function readLive(run: Exec, spec: Spec, test: string, dashboard: Dashboard | undefined, results: string): Promise<Live> {
  if (!dashboard) return { skipped: "no dashboard was resolved" };
  if ("skipped" in dashboard) return dashboard;
  rmSync(results, { force: true });
  const probe = await run(
    probeCommand(spec, test),
    {
      cwd: ROOT,
      env: {
        UNIJI_PROBE_LIVE_RESULTS: results,
        UNIJI_HERMES_LIVE_URL: dashboard.url,
        UNIJI_HERMES_LIVE_USERNAME: dashboard.username,
        UNIJI_HERMES_LIVE_PASSWORD_FILE: dashboard.passwordFile,
      },
      timeoutMs: PROBE_BUDGET_MS,
    },
  );
  const { url, relay } = dashboard;
  if (!existsSync(results)) return { url, relay, sessions: [], unchecked: tail(`${probe.stdout}\n${probe.stderr}`, 40) };
  const sessions = parseLive(readFileSync(results, "utf8"));
  if (probe.code !== 0 && sessions.every((s) => s.ok)) {
    sessions.push({ ok: false, detail: `the live probe exited ${probe.code}: ${tail(probe.stderr, 3)}` });
  }
  return { url, relay, sessions };
}

export async function runCheck(
  options: { backend: Backend; from: string; to: string; outDir: string; dashboard?: Dashboard; beside?: string },
  run: Exec = exec,
): Promise<{ markdown: string; ok: boolean; status: Status; path: string }> {
  const { backend, from, to, outDir } = options;
  const spec = BACKENDS[backend];

  const beside = spec.beside && (options.beside ?? supported(ROOT, spec.beside.backend));
  if (spec.beside && !beside) {
    throw new Error(`no supported ${spec.beside.backend} is recorded to run ${backend} under; pass --beside <version>`);
  }
  const clone = await readyClone(run, spec);
  if (clone) await checkTags(run, clone, [from, to]);

  const staging = beside ? `${to}+${beside}` : to;
  const bin = await stage(run, spec, to, join(outDir, backend, staging), beside);
  if (bin) removeOtherStagings(join(outDir, backend), staging);

  mkdirSync(outDir, { recursive: true });
  const results = join(outDir, `${backend}-${to}.jsonl`);
  rmSync(results, { force: true });
  const path = join(outDir, `${backend}-${to}.md`);
  rmSync(path, { force: true });
  const pgidFile = join(outDir, `${backend}-${to}.pgid`);
  rmSync(pgidFile, { force: true });
  rmSync(`${pgidFile}.hosts`, { force: true });
  const settled = onInterrupt(() => stopLeftover(pgidFile));
  let probe: Awaited<ReturnType<Exec>>;
  try {
    probe = await run(
      probeCommand(spec, spec.test),
      {
        cwd: ROOT,
        env: {
          ...(bin ? { UNIJI_PROBE_BIN: bin } : {}),
          ...(bin && spec.beside ? { UNIJI_PROBE_BESIDE_BIN: join(dirname(bin), spec.beside.bin) } : {}),
          UNIJI_PROBE_VERSION: to,
          UNIJI_PROBE_RESULTS: results,
          UNIJI_PROBE_PGID: pgidFile,
        },
        timeoutMs: PROBE_BUDGET_MS,
      },
    );
  } finally {
    await stopLeftover(pgidFile);
    settled();
  }
  const ran = existsSync(results);
  const readings = ran ? parseReadings(readFileSync(results, "utf8")) : new Map();
  const everyCaseGreen = casesOf(spec).every((name) => readings.get(name)?.ok);
  const unchecked =
    !ran || (probe.code !== 0 && everyCaseGreen)
      ? tail(`${probe.stdout}\n${probe.stderr}\nthe probe exited ${probe.code}`, 40)
      : undefined;
  const live = spec.live
    ? await readLive(run, spec, spec.live, options.dashboard, join(outDir, `${backend}-${to}.live.jsonl`))
    : undefined;

  const wire = spec.wire && clone ? await spec.wire(run, clone, from, to) : undefined;
  const excluded = spec.exclude.map((pattern) => `:(exclude,glob)${pattern}`);
  const surface = wire?.surface ?? spec.surface;
  const diff = clone
    ? await required(run, ["git", "-C", clone, "diff", `v${from}`, `v${to}`, "--", ...surface, ...excluded], "git diff")
    : "(no clone to diff)";
  const notes = await releaseNotes(run, backend, from, to);

  const report = assembleReport({ backend, from, to, readings, diff, wire: wire?.section, notes, unchecked, live });
  writeFileSync(path, report.markdown);
  const status: Status = unchecked !== undefined ? "unchecked" : report.ok ? "green" : "red";
  return { ...report, status, path };
}

/** A git install between releases has no version a tag diff could start from. */
export async function installedRelease(run: Exec, clone: string): Promise<string | undefined> {
  const found = await run(["git", "-C", clone, "tag", "--points-at", "HEAD"]);
  return found.code === 0 ? releaseVersions(found.stdout.split("\n"))[0] : undefined;
}

async function installedVersion(backend: Backend): Promise<string | undefined> {
  const spec = BACKENDS[backend];
  if (!isLive(spec) && spec.install) return installedRelease(exec, spec.install).catch(() => undefined);
  if (spec.beside || spec.vscodeServer) return installed(backend);
  const found = await exec([spec.bin, "--version"]).catch(() => undefined);
  return found?.code === 0 ? found.stdout.match(/\d+\.\d+\.\d+(-[\w.]+)?/)?.[0] : undefined;
}

const USAGE = [
  "usage: backend-check <paseo|hydra|hermes|opencode|orca|vscode-ahp> [version] [--from <version>] [--accept]",
  "       backend-check hydra-ahp [version] [--from <version>] [--beside <hydra version>] [--accept]",
  "       backend-check <claude-agent-acp|codex-acp> [version] [--from <version>] [--live] [--accept]",
  "       backend-check openusage [--from <version>] [--accept]",
].join("\n");

const isValue = (arg: string | undefined): arg is string => arg !== undefined && !arg.startsWith("--");

type Named = { to?: string; from?: string; beside?: string; live?: boolean };

function parseArgs(args: string[], allowed: { beside?: true; live?: true }): Named {
  const parsed: Named = {};
  for (let i = 0; i < args.length; i++) {
    const [arg, value] = [args[i] as string, args[i + 1]];
    if (arg === "--live" && allowed.live) parsed.live = true;
    else if ((arg === "--from" || (arg === "--beside" && allowed.beside)) && isValue(value)) {
      parsed[arg === "--from" ? "from" : "beside"] = value;
      i++;
    } else if (isValue(arg) && parsed.to === undefined) parsed.to = arg;
    else throw new Error(USAGE);
  }
  return parsed;
}

export const parseAdapterArgs = (args: string[]) => ({ live: false, ...parseArgs(args, { live: true }) });

export const parseBackendArgs = (args: string[], beside: boolean) => parseArgs(args, beside ? { beside: true } : {});

export async function latest(npm: string): Promise<string> {
  const registry = await fetch(`https://registry.npmjs.org/${npm}`, { signal: AbortSignal.timeout(30_000) });
  if (!registry.ok) throw new Error(`the npm registry answered ${registry.status} for ${npm}`);
  const version = (await registry.json())["dist-tags"]?.latest;
  if (!version) throw new Error(`the npm registry names no latest version of ${npm}`);
  return version;
}

function finish(backend: string, report: { markdown: string; status: Status; path: string }, accepting: boolean): number {
  console.log(report.path);
  if (!accepting) return exitCode(report.status);
  const accepted = acceptReport({ root: ROOT, backend, report, today: today() });
  (accepted.code === 0 ? console.log : console.error)(accepted.message);
  return accepted.code;
}

async function adapterMain(adapter: Adapter, args: string[], accepting: boolean): Promise<number> {
  try {
    const { live, ...named } = parseAdapterArgs(args);
    const from = named.from ?? configuredBaseline(adapter);
    if (!from) {
      console.error(`no one version of ${adapter} is readable from the configured adapters; pass --from <version>`);
      return 2;
    }
    const to = named.to ?? (await latest(`@agentclientprotocol/${adapter}`));
    const report = await checkAdapter({ adapter, from, to, outDir: join(ROOT, "target/backend-check"), live });
    return finish(adapter, report, accepting);
  } catch (error) {
    console.error(error instanceof Error ? error.message : error);
    return 2;
  }
}

async function openUsageMain(args: string[], accepting: boolean): Promise<number> {
  const fromAt = args.indexOf("--from");
  const to = await installed("openusage");
  if (!to) {
    console.error("no OpenUsage app is installed to read");
    return 2;
  }
  const from = fromAt >= 0 ? args[fromAt + 1] : supported(ROOT, "openusage");
  const report = await runOpenUsageCheck({ from, to, outDir: join(ROOT, "target/backend-check") });
  return finish("openusage", report, accepting);
}

async function main(argv: string[]): Promise<number> {
  const accepting = argv.includes("--accept");
  const args = argv.filter((arg) => arg !== "--accept");
  if (args[0] === "openusage") return openUsageMain(args.slice(1), accepting);
  if (args[0] !== undefined && isAdapter(args[0])) return adapterMain(args[0], args.slice(1), accepting);
  const backend = args[0] as Backend;
  if (!(backend in BACKENDS)) {
    console.error(USAGE);
    return 2;
  }
  const spec = BACKENDS[backend];
  try {
    const named = parseBackendArgs(args.slice(1), spec.beside !== undefined);
    const from = named.from ?? (await installedVersion(backend));
    if (!from) {
      const where = isLive(spec) ? `no ${spec.bin} installed` : `${spec.install} is not checked out at a vX.Y.Z release tag`;
      console.error(`${where} to read a baseline from; pass --from <version>`);
      return 2;
    }
    let to = named.to;
    if (!to && spec.npm) {
      const registry = await fetch(`https://registry.npmjs.org/${spec.npm}`);
      if (!registry.ok) {
        console.error(`the npm registry answered ${registry.status} for ${spec.npm}`);
        return 2;
      }
      to = newestTag((await registry.json())["dist-tags"]);
    } else if (!to) {
      const clone = await readyClone(exec, spec);
      to = clone
        ? newestReleaseTag((await exec(["git", "-C", clone, "tag", "--list", "v*"])).stdout.split("\n"))
        : await newestServer();
    }
    const dashboard = spec.live
      ? await resolveDashboard({ env: process.env, home: homedir() })
      : undefined;
    const report = await runCheck({ backend, from, to, outDir: join(ROOT, "target/backend-check"), dashboard, beside: named.beside });
    return finish(backend, report, accepting);
  } catch (error) {
    console.error(error instanceof Error ? error.message : error);
    return 2;
  }
}

if (import.meta.main) {
  stopOnSignals();
  process.exit(await main(process.argv.slice(2)));
}
