// A claude-agent-acp or codex-acp release against the daemon that runs it: the names both spell, a probe and a scripted turn.

import { existsSync, mkdirSync, readFileSync, readdirSync, realpathSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";

import { liveTurn } from "./adapter-live.ts";
import { probeAdapter } from "./adapter-probe.ts";
import { type Exec, ROOT, type Status, cell, checkTags, cloneOf, compare, ensureClone, exec, removeOtherStagings, stageNpm, tail } from "./release-check.ts";

export const ADAPTERS = ["claude-agent-acp", "codex-acp"] as const;
export type Adapter = (typeof ADAPTERS)[number];
export const isAdapter = (name: string): name is Adapter => (ADAPTERS as readonly string[]).includes(name);

const SCOPE = "@agentclientprotocol";
export const PROBE_CASES = ["initialize", "session"] as const;
export const LIVE_CASES = ["tool", "permission", "background", "stop", "subagent", "fork", "rewind"] as const;

type UsedName = { name: string; roles: string[]; adapters: string[] };
/** What `crates/uniji-probe/examples/adapter-contract.rs` prints. */
export type Contract = { clientCapabilities: unknown; names: UsedName[] };

export type Reading = { case: string; ok: boolean; detail: string };
type Session = { configOptions: unknown[] } | { needsSignIn: true } | { failed: string };
export type Probe = { initialize: unknown; session: Session } | { failed: string };

function javascript(dir: string): string[] {
  if (!existsSync(dir)) return [];
  return readdirSync(dir, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile() && entry.name.endsWith(".js"))
    .map((entry) => join(entry.parentPath, entry.name));
}

const withoutComments = (source: string) => source.replace(/\/\*[\s\S]*?\*\//g, "").replace(/^\s*\/\/.*$/gm, "");

const NAME_PATTERNS = [
  /\b(?:const|let|var)\s+(?:\w*AIR_\w+_(?:KEY|CAPABILITY)|\w+_META_KEY)\s*=\s*"([^"]+)"/g,
  /\bjetbrains\??\.air\??\.([A-Za-z]\w*)/g,
  /\bair\["(\w+)"\]/g,
  /"(async_task_\w+|subagent_spawned|subagent_state_update|_session\/[\w/]+)"/g,
];

/** The AIR names an adapter's package spells, from its constants and the members it reads. */
export function packageNames(dir: string): Set<string> {
  const files = javascript(join(dir, "dist"));
  if (!files.length) throw new Error(`${dir}/dist holds no JavaScript to read names from`);
  const names = new Set<string>();
  for (const file of files) {
    const source = withoutComments(readFileSync(file, "utf8"));
    for (const pattern of NAME_PATTERNS) for (const match of source.matchAll(pattern)) if (match[1]) names.add(match[1]);
  }
  return names;
}

type NameChange = { name: string; used: string | undefined };
export type ComparedNames = {
  added: NameChange[];
  removed: NameChange[];
  red: string[];
  /** Names the adapter is listed for that its baseline does not spell: the reading is at fault, not the release. */
  unreadable: string[];
  notServed: string[];
};

export function compareNames(contract: Contract, adapter: Adapter, from: Set<string>, to: Set<string>): ComparedNames {
  const use = (name: string) => contract.names.find((used) => used.name === name)?.roles.join(", ");
  const change = (name: string): NameChange => ({ name, used: use(name) });
  const served = contract.names.filter((used) => used.adapters.includes(adapter)).map((used) => used.name);
  const removed = [...from].filter((name) => !to.has(name)).toSorted();
  return {
    added: [...to].filter((name) => !from.has(name)).toSorted().map(change),
    removed: removed.map(change),
    red: removed.filter((name) => use(name) !== undefined),
    unreadable: served.filter((name) => !from.has(name)),
    notServed: contract.names.filter((used) => !used.adapters.includes(adapter)).map((used) => used.name),
  };
}

type Section = { version: string; text: string };

function sections(changelog: string): Section[] {
  return changelog
    .split(/^(?=## )/m)
    .map((text) => ({ version: text.match(/^## \[?(\d+\.\d+\.\d+[^\s\])]*)/)?.[1] ?? "", text }))
    .filter((section) => section.version);
}

const breakingLines = ({ version, text }: Section) =>
  (text.match(/^### .*BREAKING CHANGES\n([\s\S]*?)(?=^### |$(?![\s\S]))/m)?.[1] ?? "")
    .split("\n")
    .filter((line) => line.startsWith("* "))
    .map((line) => `- ${version}: ${line.slice(2)}`);

export function rangeNotes(changelog: string, from: string, to: string): string {
  const all = sections(changelog);
  if (!all.some(({ version }) => version === to)) throw new Error(`the changelog has no section for ${to}`);
  const range = all.filter(({ version }) => compare(version, from) > 0 && compare(version, to) <= 0);
  const breaking = range.flatMap(breakingLines);
  return ["### Breaking", "", ...(breaking.length ? breaking : ["(none marked)"]), "", ...range.map(({ text }) => `#${text.trimEnd()}\n`)].join("\n");
}

const pinned = (command: string, adapter: Adapter) => command.match(new RegExp(`${SCOPE}/${adapter}@(\\d+\\.\\d+\\.\\d+[^\\s'"]*)`))?.[1];

function packageVersion(path: string, adapter: Adapter): string | undefined {
  if (!existsSync(path)) return undefined;
  for (let dir = dirname(realpathSync(path)); dir !== dirname(dir); dir = dirname(dir)) {
    const manifest = join(dir, "package.json");
    if (!existsSync(manifest)) continue;
    const { name, version } = JSON.parse(readFileSync(manifest, "utf8"));
    return name === `${SCOPE}/${adapter}` ? version : undefined;
  }
  return undefined;
}

function commandVersion(command: string, adapter: Adapter): string | undefined {
  const pin = pinned(command, adapter);
  if (pin) return pin;
  const paths = command.split(/\s+/).filter((word) => word.includes("/") && !word.includes("="));
  return paths.map((path) => packageVersion(path, adapter)).find((version) => version !== undefined);
}

/** `undefined` when no one configured command says which version it runs. */
export function configuredVersion(adapter: Adapter, toml: string): string | undefined {
  const config = Bun.TOML.parse(toml) as { agents?: Record<string, { command?: string }> };
  const versions = new Set(
    Object.values(config.agents ?? {})
      .map(({ command }) => (command ? commandVersion(command, adapter) : undefined))
      .filter((version) => version !== undefined),
  );
  return versions.size === 1 ? [...versions][0] : undefined;
}

export function configuredBaseline(adapter: Adapter): string | undefined {
  const config = join(process.env.XDG_CONFIG_HOME ?? join(homedir(), ".config"), "uniji/config.toml");
  return existsSync(config) ? configuredVersion(adapter, readFileSync(config, "utf8")) : undefined;
}

/** An entry's own id, so one inserted or moved does not shift every entry after it. */
function entryKey(entry: unknown, index: string): string {
  if (typeof entry === "string") return entry;
  const { id, value, name } = (entry ?? {}) as Record<string, unknown>;
  const key = [id, value, name].find((candidate) => typeof candidate === "string");
  return key === undefined ? index : String(key);
}

const entriesByKey = (list: unknown[]) => new Map(list.map((entry, index) => [entryKey(entry, String(index)), entry]));

/** Lists whose shared entries changed places, since a client can read rank from position. */
function reordered(from: unknown, to: unknown, path = ""): string[] {
  if (Array.isArray(from) && Array.isArray(to)) {
    const [before, after] = [entriesByKey(from), entriesByKey(to)];
    const shared = (keys: Map<string, unknown>, other: Map<string, unknown>) => [...keys.keys()].filter((key) => other.has(key));
    const [was, is] = [shared(before, after), shared(after, before)];
    const moved = was.join() === is.join() ? [] : [`- ${path} order: ${was.join(", ")}`, `+ ${path} order: ${is.join(", ")}`];
    return [...moved, ...was.flatMap((key) => reordered(before.get(key), after.get(key), `${path}[${key}]`))];
  }
  if (from === null || to === null || typeof from !== "object" || typeof to !== "object") return [];
  return Object.entries(from).flatMap(([key, held]) => reordered(held, (to as Record<string, unknown>)[key], path ? `${path}.${key}` : key));
}

function leaves(value: unknown, path = ""): Map<string, string> {
  if (value === null || typeof value !== "object" || Object.keys(value).length === 0)
    return new Map([[path, JSON.stringify(value)]]);
  const child = (key: string) =>
    Array.isArray(value) ? `${path}[${entryKey(value[Number(key)], key)}]` : path ? `${path}.${key}` : key;
  return new Map(Object.entries(value).flatMap(([key, held]) => [...leaves(held, child(key))]));
}

export function diffAnswers(from: unknown, to: unknown): string[] {
  const [before, after] = [leaves(from), leaves(to)];
  const paths = [...new Set([...before.keys(), ...after.keys()])];
  const changes = paths.flatMap((path) => {
    if (before.get(path) === after.get(path)) return [];
    return [
      ...(before.has(path) ? [`- ${path}: ${before.get(path)}`] : []),
      ...(after.has(path) ? [`+ ${path}: ${after.get(path)}`] : []),
    ];
  });
  return [...changes, ...reordered(from, to)];
}

type Initialized = {
  agentInfo?: { version?: string };
  _meta?: { jetbrains?: { air?: { capabilities?: string[] } } };
};
const advertisedCapabilities = (answer: unknown) => (answer as Initialized)._meta?.jetbrains?.air?.capabilities ?? [];

function judgeSession(from: Session, to: Session): Reading {
  const reading = (ok: boolean, detail: string): Reading => ({ case: "session", ok, detail });
  if ("failed" in to) return reading("failed" in from, to.failed);
  if ("needsSignIn" in to)
    return "needsSignIn" in from
      ? reading(true, "needs a sign-in on both; config options not read")
      : reading(false, "now needs a sign-in to open a session");
  return reading(true, `${to.configOptions.length} config options`);
}

/** The two versions' answers, judged; a version that could not be read is unchecked rather than red. */
export function judgeProbes(
  contract: Contract,
  from: Probe,
  to: Probe,
  fromVersion: string,
  toVersion: string,
): { readings: Reading[]; unchecked: string[]; advertised: string[] } {
  const readings: Reading[] = [];
  const unchecked: string[] = [];
  const answeredAs = (probe: Probe, version: string) => {
    if ("failed" in probe) return;
    const answered = (probe.initialize as Initialized).agentInfo?.version;
    if (answered !== version) unchecked.push(`${version}: the staged adapter answered as ${answered ?? "no version"}`);
  };
  if ("failed" in from) unchecked.push(`${fromVersion}: ${from.failed}`);
  answeredAs(from, fromVersion);
  answeredAs(to, toVersion);
  if ("failed" in to) readings.push({ case: "initialize", ok: false, detail: to.failed });
  if ("failed" in from || "failed" in to) return { readings, unchecked, advertised: [] };

  const declared = contract.names.filter(({ roles }) => roles.includes("declared")).map(({ name }) => name);
  const [before, after] = [advertisedCapabilities(from.initialize), advertisedCapabilities(to.initialize)];
  const lost = declared.filter((name) => before.includes(name) && !after.includes(name));
  readings.push({
    case: "initialize",
    ok: lost.length === 0,
    detail: lost.length ? `no longer advertises ${lost.join(", ")}, which the daemon declares` : "",
  });
  if ("failed" in from.session && "failed" in to.session) unchecked.push(`${fromVersion}: ${from.session.failed}`);
  readings.push(judgeSession(from.session, to.session));
  const options = (session: Session) => ("configOptions" in session ? session.configOptions : []);
  return {
    readings,
    unchecked,
    advertised: [
      ...diffAnswers(from.initialize, to.initialize),
      ...diffAnswers({ configOptions: options(from.session) }, { configOptions: options(to.session) }),
    ],
  };
}

type ReportInput = {
  backend: string;
  from: string;
  to: string;
  names: ComparedNames;
  readings: Reading[];
  advertised: string[];
  notes: string;
  contractDiff: string;
  sourceStat: string;
  diffPath: string;
  unchecked: string[];
  live?: Reading[];
};

function caseTable(cases: readonly string[], readings: Reading[]): { lines: string[]; ok: boolean } {
  const rows = cases.map((name) => {
    const reading = readings.find((r) => r.case === name);
    if (!reading) return { ok: false, row: `| ${name} | ❌ absent | |` };
    return { ok: reading.ok, row: `| ${name} | ${reading.ok ? "✅" : "❌"} | ${cell(reading.detail)} |` };
  });
  const extra = readings.filter((r) => !cases.includes(r.case));
  return {
    ok: rows.every((r) => r.ok) && extra.every((r) => r.ok),
    lines: ["| Case | Result | Detail |", "| --- | --- | --- |", ...rows.map((r) => r.row), ...extra.map((r) => `| ${r.case} | ${r.ok ? "✅" : "❌"} | ${cell(r.detail)} |`), ""],
  };
}

const fenced = (language: string, text: string) => ["```" + language, text.trimEnd() || "(no change)", "```", ""];

export function assembleAdapterReport(input: ReportInput): { markdown: string; status: Status } {
  const { names } = input;
  const probes = caseTable(PROBE_CASES, input.readings);
  const live = input.live && caseTable(LIVE_CASES, input.live);
  const red = names.red.length > 0 || !probes.ok || (live !== undefined && !live.ok);
  const unread = [
    ...input.unchecked,
    ...names.unreadable.map((name) => `${input.from} does not spell ${name}, which ${input.backend} is listed for`),
  ];
  const status: Status = unread.length ? "unchecked" : red ? "red" : "green";
  const verdict = { green: "✅ green", red: "❌ red", unchecked: "⚠️ not checked" }[status];
  const row = (change: string) => (named: NameChange) =>
    `| ${named.name} | ${change} | ${named.used ?? "not used"} | ${change === "removed" && named.used ? "❌" : ""} |`;
  const rows = [...names.removed.map(row("removed")), ...names.added.map(row("added"))];
  const markdown = [
    `# ${input.backend} ${input.from} → ${input.to}   ${verdict}`,
    "",
    ...(unread.length ? ["## Not checked", "", ...unread.map((line) => `- ${line}`), ""] : []),
    "## AIR names",
    "",
    "Names the two packages spell. A removed name Uniji uses is red.",
    "",
    "| Name | Change | Uniji | |",
    "| --- | --- | --- | --- |",
    ...(rows.length ? rows : ["| (none) | | | |"]),
    "",
    `Used by Uniji and not served by this adapter: ${names.notServed.join(", ") || "none"}.`,
    "",
    "## Probe, no model",
    "",
    ...probes.lines,
    "## What each version advertises",
    "",
    ...fenced("diff", input.advertised.join("\n")),
    ...(live ? ["## Live turn", "", "Scripted model: the adapter, its CLI and the daemon are real, and no token is spent.", "", ...live.lines] : []),
    "## Release notes",
    "",
    input.notes.trimEnd(),
    "",
    "## Contract diff",
    "",
    "`docs/air-extensions.md`, the adapter's own statement of the extension.",
    "",
    ...fenced("diff", input.contractDiff),
    "## Source diff",
    "",
    `The source that names AIR at either tag. The whole diff: ${input.diffPath}`,
    "",
    ...fenced("text", input.sourceStat),
  ].join("\n");
  return { markdown, status };
}

async function required(run: Exec, argv: string[], what: string, options?: Parameters<Exec>[1]): Promise<string> {
  const done = await run(argv, options);
  if (done.code !== 0) throw new Error(`${what} failed:\n${tail(`${done.stdout}\n${done.stderr}`, 40)}`);
  return done.stdout;
}

const EXAMPLE_BUDGET_MS = 20 * 60_000;

async function readContract(run: Exec): Promise<Contract> {
  const printed = await required(
    run,
    ["cargo", "run", "--quiet", "-p", "uniji-probe", "--example", "adapter-contract"],
    "the adapter-contract example",
    { cwd: ROOT, timeoutMs: EXAMPLE_BUDGET_MS },
  );
  const contract = JSON.parse(printed) as Contract;
  if (!contract.names?.length || !contract.clientCapabilities) throw new Error("the adapter-contract example printed no AIR name");
  return contract;
}

const TESTS = [":(exclude,glob)**/tests/**", ":(exclude,glob)**/__tests__/**", ":(exclude,glob)**/*.test.ts"];
const AIR_SOURCE = "isAir|[Aa]irClient|[Aa]irExtension|air-extension|AIR_|airOnly|AirMeta|jetbrains";

async function airSource(run: Exec, clone: string, versions: string[], contract: Contract): Promise<string[]> {
  const quoted = contract.names.filter(({ roles }) => !roles.includes("envelope")).map(({ name }) => `"${name}"`);
  const files = new Set<string>();
  for (const version of versions) {
    const tag = `v${version}`;
    const found = await run(["git", "-C", clone, "grep", "-l", "-E", [AIR_SOURCE, ...quoted].join("|"), tag, "--", "src", ...TESTS]);
    // `git grep` exits 1 for no match, and a tag whose source names AIR nowhere was not read.
    if (found.code !== 0) throw new Error(`no source file at ${tag} names AIR:\n${found.stderr}`);
    for (const line of found.stdout.split("\n").filter(Boolean)) files.add(line.replace(`${tag}:`, ""));
  }
  return [...files].toSorted();
}

type Options = { adapter: Adapter; from: string; to: string; outDir: string; live: boolean };
type Deps = {
  run?: Exec;
  probe?: (bin: string, version: string, contract: Contract, adapter: Adapter) => Promise<Probe>;
  live?: (bin: string, adapter: Adapter, outDir: string) => Promise<Reading[]>;
};

export async function checkAdapter(options: Options, deps: Deps = {}): Promise<{ markdown: string; status: Status; path: string }> {
  const { adapter, from, to, outDir } = options;
  const run = deps.run ?? exec;
  const probe = deps.probe ?? ((bin, _version, contract) => probeAdapter(bin, adapter, contract.clientCapabilities));
  const live = deps.live ?? liveTurn;
  const upstream = `agentclientprotocol/${adapter}`;
  const clone = cloneOf(upstream);
  const backendDir = join(outDir, adapter);

  await ensureClone(run, upstream, clone, true);
  await run(["git", "-C", clone, "fetch", "--quiet", "--tags"]);
  await checkTags(run, clone, [from, to]);
  const contract = await readContract(run);

  const stagings = [];
  for (const version of new Set([from, to])) {
    const dir = join(backendDir, version);
    const bin = await stageNpm(run, { pkg: `${SCOPE}/${adapter}`, bin: adapter, to: version }, dir);
    stagings.push({ version, bin, names: packageNames(join(dir, "node_modules", SCOPE, adapter)) });
  }
  removeOtherStagings(backendDir, from, to);
  const staged = (version: string) => stagings.find((s) => s.version === version)!;

  const answers = [];
  for (const version of [from, to]) answers.push(await probe(staged(version).bin, version, contract, adapter));
  const judged = judgeProbes(contract, answers[0]!, answers[1]!, from, to);
  const liveReadings = options.live ? await live(staged(to).bin, adapter, outDir) : undefined;

  const diff = (...args: string[]) => required(run, ["git", "-C", clone, "diff", `v${from}`, `v${to}`, ...args], "git diff");
  const files = await airSource(run, clone, [from, to], contract);
  const changelog = await required(run, ["git", "-C", clone, "show", `v${to}:CHANGELOG.md`], `the changelog of v${to}`);

  mkdirSync(outDir, { recursive: true });
  const diffPath = join(outDir, `${adapter}-${to}.diff`);
  writeFileSync(diffPath, await diff("--", ...files));
  const report = assembleAdapterReport({
    backend: adapter,
    from,
    to,
    names: compareNames(contract, adapter, staged(from).names, staged(to).names),
    ...judged,
    notes: rangeNotes(changelog, from, to),
    contractDiff: await diff("--", "docs/air-extensions.md"),
    sourceStat: await diff("--stat", "--", ...files),
    diffPath,
    live: liveReadings,
  });
  const path = join(outDir, `${adapter}-${to}.md`);
  writeFileSync(path, report.markdown);
  return { ...report, path };
}
