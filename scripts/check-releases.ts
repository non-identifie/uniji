// What the backend-check workflow decides: which releases to check, and what a report changes on GitHub.
// `plan` runs before any upstream code. `settle` reads the reports as untrusted data.

import { appendFileSync, existsSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";

import { ADAPTERS, isAdapter } from "./adapter-check.ts";
import { BACKENDS, type Backend, isLive, latest, newestReleaseTag } from "./backend-check.ts";
import { VERSIONS, verdictOf } from "./backend-versions.ts";
import { ROOT, cell, compare } from "./release-check.ts";
import { newestServer } from "./vscode-server.ts";

const RECORDS = "docs/backends/checks";
export const LABEL = "backend-check";
const BRANCHES = "backend-check/";
const CI = ".github/workflows/ci.yml";

const PROBED = Object.keys(BACKENDS) as Backend[];
const REPLAY_ONLY: string[] = PROBED.filter((backend) => !isLive(BACKENDS[backend]));

/** Every backend whose release a check on Linux can run. */
export const CHECKED: string[] = [
  ...ADAPTERS,
  ...PROBED.filter((backend) => isLive(BACKENDS[backend]) && !BACKENDS[backend].orcaApp),
].toSorted();

const VERSION = /^\d{1,9}\.\d{1,9}\.\d{1,9}(-[0-9A-Za-z.]{1,40})?$/;
export const isVersion = (value: unknown): value is string => typeof value === "string" && VERSION.test(value);

export type Due = { backend: string; from: string; to: string; beside?: string };

/** One backend's entry of the public record. */
export type Recorded = { version: string; checked: string; record: string; run: string };
export type PublicRecord = Record<string, Recorded>;

const HEADER = [
  "# The version of each backend its check last read green, the report that backs it and the run",
  "# that made it. Written by .github/workflows/backend-check.yml.",
].join("\n");

export function formatRecord(entries: PublicRecord): string {
  const tables = Object.keys(entries)
    .toSorted()
    .map((backend) => {
      const { version, checked, record, run } = entries[backend] as Recorded;
      return [`[${backend}]`, ...Object.entries({ version, checked, record, run }).map(([key, value]) => `${key} = ${JSON.stringify(value)}`)].join("\n");
    });
  return `${[HEADER, ...tables].join("\n\n")}\n`;
}

/** The record, refused whole when an entry is not one this script would write. */
export function parseRecord(toml: string): PublicRecord {
  const entries = Bun.TOML.parse(toml) as PublicRecord;
  // A replay-only backend's entry claims a check that never ran its release.
  for (const backend of REPLAY_ONLY) delete entries[backend];
  for (const [backend, entry] of Object.entries(entries)) {
    if (!CHECKED.includes(backend) || !isVersion(entry.version)) throw new Error(`${VERSIONS} holds a malformed entry for ${JSON.stringify(backend)}`);
  }
  return entries;
}

export const recordPath = (backend: string, version: string) => `${RECORDS}/${backend}-${version}.md`;

export function parseDue(json: string): Due[] {
  const list: unknown = JSON.parse(json);
  if (!Array.isArray(list)) throw new Error("the plan is not a list");
  return list.map((due) => {
    const { backend, from, to, beside } = (due ?? {}) as Record<string, unknown>;
    if (typeof backend !== "string" || !CHECKED.includes(backend)) throw new Error(`the plan names no known backend: ${JSON.stringify(backend)}`);
    if (!isVersion(from) || !isVersion(to) || (beside !== undefined && !isVersion(beside))) throw new Error(`the plan has a malformed version for ${backend}`);
    return { backend, from, to, ...(beside === undefined ? {} : { beside }) };
  });
}

export const releaseMarker = (checks: { backend: string; to: string }[]) =>
  `<!-- backend-check: ${checks.map(({ backend, to }) => `${backend} ${to}`).join(", ")} -->`;

/** The `<backend> <version>` pairs a pull request's first line says it records. */
export function recordedBy(body: string | null): string[] {
  const marker = body?.split("\n", 1)[0]?.match(/^<!-- backend-check: (.+) -->\r?$/)?.[1];
  return marker?.split(", ") ?? [];
}

export type Newest = { newest: string } | { error: string };

export function planOf(newest: Record<string, Newest>, record: PublicRecord, pending: string[]): { due: Due[]; unread: string[] } {
  const due: Due[] = [];
  const unread: string[] = [];
  for (const [backend, reading] of Object.entries(newest)) {
    if ("error" in reading) {
      unread.push(`${backend}: ${reading.error}`);
      continue;
    }
    const to = reading.newest;
    const recorded = record[backend]?.version;
    if (recorded !== undefined && compare(to, recorded) <= 0) continue;
    if (pending.includes(`${backend} ${to}`)) continue;
    const host = isAdapter(backend) ? undefined : BACKENDS[backend as Backend].beside?.backend;
    const beside = host && (record[host]?.version ?? versionOf(newest[host]));
    if (host && !beside) unread.push(`${backend}: no ${host} version is known to run it under`);
    // With nothing recorded there is no version to compare with, so the first check compares a release with itself.
    else due.push({ backend, from: recorded ?? to, to, ...(beside ? { beside } : {}) });
  }
  return { due, unread };
}

const versionOf = (reading: Newest | undefined) => (reading && "newest" in reading ? reading.newest : undefined);

async function newestOf(backend: string, token: string): Promise<string> {
  if (isAdapter(backend)) return latest(`@agentclientprotocol/${backend}`);
  const spec = BACKENDS[backend as Backend];
  if (spec.npm) return latest(spec.npm);
  if (spec.vscodeServer) return newestServer();
  // A tag is pushed before its release has its files.
  const { tag_name: tag } = await github(token)("GET", `/repos/${spec.release}/releases/latest`);
  return newestReleaseTag([String(tag)]);
}

const READ_ATTEMPTS = 3;

export async function readNewest(backend: string, read: (backend: string) => Promise<string>, pauseMs = 5_000): Promise<Newest> {
  let error = "";
  for (let attempt = 0; attempt < READ_ATTEMPTS; attempt++) {
    if (attempt > 0) await Bun.sleep(pauseMs);
    try {
      const newest = await read(backend);
      if (isVersion(newest)) return { newest };
      error = `its newest release has a malformed version: ${JSON.stringify(newest).slice(0, 80)}`;
    } catch (thrown) {
      error = thrown instanceof Error ? thrown.message : String(thrown);
    }
  }
  return { error };
}

/** Text from a report as one table cell that GitHub renders as nothing but text. */
const inert = (text: string) => {
  const plain = text.replace(/[\p{Cc}\p{Cf}]/gu, " ").replaceAll("\\|", "|").replaceAll("`", "'").trim().slice(0, 200);
  return plain ? `\`${cell(plain)}\`` : "";
};

/** A code block no line of the text can close. */
function fenced(text: string): string {
  const longest = Math.max(2, ...[...text.matchAll(/`+/g)].map(([run]) => run.length));
  const fence = "`".repeat(longest + 1);
  return `${fence}text\n${text}\n${fence}`;
}

export type Judged = Due & {
  status: "green" | "red" | "unchecked";
  /** Why a report that is missing or malformed was not read. */
  refused?: string;
  verdict: string;
  cases: { name: string; ok: boolean; detail: string }[];
  report: string;
};

const CASE = /^\| ([a-z][a-z-]{0,40}) \| (✅|❌|❌ absent) \| (.*)\|$/;
const VERDICT = /# \S+ \S+ → \S+\s+((?:✅|❌|⚠️) [a-z ·]{1,60})$/u;

const CASE_SECTIONS = new Set(["Live probe", "Tape replay", "Probe, no model", "Live turn"]);
/** From the first of these on, a report quotes upstream, whose own headings and tables are not the check's. */
const UPSTREAM_SECTIONS = new Set(["Protocol diff", "Release notes", "Contract diff", "Source diff"]);

function casesOf(report: string): Judged["cases"] {
  const cases: Judged["cases"] = [];
  let reading = false;
  for (const line of report.split("\n")) {
    const heading = line.match(/^## (.+)$/)?.[1];
    if (heading !== undefined && UPSTREAM_SECTIONS.has(heading)) break;
    if (heading !== undefined) reading = CASE_SECTIONS.has(heading);
    const found = reading ? line.match(CASE) : null;
    if (found) cases.push({ name: found[1] as string, ok: found[2] === "✅", detail: found[2] === "❌ absent" ? "absent" : (found[3] as string) });
  }
  return cases;
}

/** What a report says of the check the plan asked for; one that says anything else is refused, never green. */
export function judge(due: Due, report: string | undefined): Judged {
  const refuse = (refused: string): Judged => ({ ...due, status: "unchecked", refused, verdict: "⚠️ not checked", cases: [], report: "" });
  if (report === undefined) return refuse("the check left no report");
  const title = report.split("\n", 1)[0] ?? "";
  const read = verdictOf(report);
  const verdict = title.match(VERDICT)?.[1]?.trim();
  if (!read || !verdict) return refuse("the report's title is malformed");
  if (!CHECKED.includes(read.backend) || !isVersion(read.from) || !isVersion(read.to)) return refuse("the report's backend or version is malformed");
  if (read.backend !== due.backend || read.from !== due.from || read.to !== due.to) return refuse("the report is of another release than the one checked");
  const cases = casesOf(report);
  if (read.green && (!cases.length || cases.some(({ ok }) => !ok))) return refuse("the report reads green over a case that did not pass");
  return { ...due, status: read.green ? "green" : verdict.startsWith("❌") ? "red" : "unchecked", verdict, cases, report };
}

const MAX_REPORT_BYTES = 4 * 1024 * 1024;

const isReadable = (path: string) => existsSync(path) && statSync(path).isFile() && statSync(path).size <= MAX_REPORT_BYTES;

/**
 * download-artifact extracts a lone artifact into `dir` itself, and several into a directory each.
 * https://github.com/actions/download-artifact/blob/v8/src/download-artifact.ts
 */
export function readReport(dir: string, { backend, to }: Due): string | undefined {
  const name = `${backend}-${to}.md`;
  const path = [join(dir, `report-${backend}`, name), join(dir, name)].find(isReadable);
  return path && readFileSync(path, "utf8");
}

const caseTable = (cases: Judged["cases"]) => [
  "| Case | Result | Detail |",
  "| --- | --- | --- |",
  ...cases.map(({ name, ok, detail }) => `| ${name} | ${ok ? "✅" : "❌"} | ${inert(detail)} |`),
];

export function recordOf(check: Judged, runUrl: string, today: string): string {
  return [`# ${check.backend} ${check.from} → ${check.to} ${check.verdict}`, "", `Checked on ${today} by [this run](${runUrl}).`, "", ...caseTable(check.cases), ""].join("\n");
}

const REPORT_EXCERPT = 30_000;
const ISSUE_ROWS = 50;
/** A fence must outrun the longest run it quotes, so long runs would double the body. */
const LONG_BACKTICKS = /`{9,}/g;

export function issueOf(check: Judged, runUrl: string): { title: string; body: string } {
  const { backend, from, to, status, refused, cases, report } = check;
  const title = status === "red" ? `🐛 ${backend} ${to} fails its backend check` : `⚠️ ${backend} ${to} could not be checked`;
  const cut = report.length > REPORT_EXCERPT ? " Cut here; the run keeps the whole report." : "";
  const excerpt = report.slice(0, REPORT_EXCERPT).replace(LONG_BACKTICKS, "`".repeat(8));
  const shown = cases.toSorted((a, b) => Number(a.ok) - Number(b.ok)).slice(0, ISSUE_ROWS);
  const left = cases.length - shown.length;
  const body = [
    `<!-- backend-check: ${backend} -->`,
    `The check of ${backend} ${to}, from ${from}, reads **${status === "red" ? "red" : "not checked"}** in [this run](${runUrl}).`,
    "Each run that reads the same edits this issue, and the first green one closes it.",
    ...(refused ? ["", `No verdict was read: ${refused}.`] : []),
    ...(shown.length ? ["", ...caseTable(shown)] : []),
    ...(left ? ["", `${left} more case rows are left out; the run's report holds them all.`] : []),
    ...(report ? ["", `The report, as the check wrote it.${cut}`, "", fenced(excerpt)] : []),
    "",
  ].join("\n");
  return { title, body };
}

/** GitHub's REST API; `undefined` for a 404. */
export type Api = (method: string, path: string, body?: unknown) => Promise<any>;

export class GitHubError extends Error {
  constructor(readonly status: number, message: string) {
    super(message);
  }
}

export const github =
  (token: string): Api =>
  async (method, path, body) => {
    const answer = await fetch(`https://api.github.com${path}`, {
      method,
      headers: { Accept: "application/vnd.github+json", Authorization: `Bearer ${token}`, "X-GitHub-Api-Version": "2022-11-28" },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: AbortSignal.timeout(30_000),
    });
    if (answer.status === 404 && method === "GET") return undefined;
    const text = await answer.text();
    if (!answer.ok) throw new GitHubError(answer.status, `${method} ${path} answered ${answer.status}: ${text.slice(0, 300)}`);
    return text ? JSON.parse(text) : undefined;
  };

type Pull = {
  number: number;
  body: string | null;
  mergeable?: boolean | null;
  user: { login: string };
  head: { ref: string; sha: string; repo: { full_name: string } | null };
};
type Issue = { number: number; title: string; body: string | null; pull_request?: unknown };

/** Only an account that can write to the repository can push such a branch to it. */
async function openRecords(api: Api, repo: string): Promise<Pull[]> {
  const pulls: Pull[] = await api("GET", `/repos/${repo}/pulls?state=open&base=main&per_page=100`);
  return pulls.filter(({ head }) => head.repo?.full_name === repo && head.ref.startsWith(BRANCHES));
}

export type Target = {
  api: Api;
  /** Reads workflow runs, which the app that writes has no permission for. */
  runs: Api;
  repo: string;
  /** The app's bot account: nobody else's issue or pull request is touched. */
  login: string;
  runUrl: string;
  /** Unique to this attempt of this run. */
  runKey: string;
  today: string;
};

export const names = (checks: { backend: string; to: string }[]) =>
  checks.length > 2 ? `${checks.length} backend checks` : checks.map(({ backend, to }) => `${backend} ${to}`).join(" and ");

async function recordAt(api: Api, repo: string, ref: string): Promise<PublicRecord> {
  const file = await api("GET", `/repos/${repo}/contents/${VERSIONS}?ref=${ref}`);
  return file ? parseRecord(Buffer.from(file.content, "base64").toString("utf8")) : {};
}

/** Opens one pull request recording every green check, and returns its number. */
async function openRecord(target: Target, greens: Judged[]): Promise<number> {
  const { api, repo, runUrl, today } = target;
  const git = `/repos/${repo}/git`;
  const head = (await api("GET", `${git}/ref/heads/main`)).object.sha;
  const base = await api("GET", `${git}/commits/${head}`);
  const entries = await recordAt(api, repo, head);

  const written = new Map<string, string | null>();
  for (const check of greens) {
    const record = recordPath(check.backend, check.to);
    const previous = entries[check.backend]?.version;
    if (previous !== undefined && previous !== check.to) written.set(recordPath(check.backend, previous), null);
    written.set(record, recordOf(check, runUrl, today));
    entries[check.backend] = { version: check.to, checked: today, record, run: runUrl };
  }
  written.set(VERSIONS, formatRecord(entries));

  const blob = { mode: "100644", type: "blob" };
  const tree = await api("POST", `${git}/trees`, {
    base_tree: base.tree.sha,
    tree: [...written].map(([path, content]) => (content === null ? { path, ...blob, sha: null } : { path, ...blob, content })),
  });
  const title = `✅ (probe): Record ${names(greens)}`;
  const commit = await api("POST", `${git}/commits`, { message: title, tree: tree.sha, parents: [head] });
  const branch = `${BRANCHES}${target.runKey}`;
  await api("POST", `${git}/refs`, { ref: `refs/heads/${branch}`, sha: commit.sha });
  try {
    const body = [releaseMarker(greens), `Read green by [this run](${runUrl}):`, "", ...greens.map(({ backend, from, to }) => `- ${backend} ${from} → ${to}`), ""].join("\n");
    return (await api("POST", `/repos/${repo}/pulls`, { title, head: branch, base: "main", body })).number;
  } catch (error) {
    await api("DELETE", `${git}/refs/heads/${branch}`);
    throw error;
  }
}

async function openIssues(api: Api, repo: string, creator?: string): Promise<Issue[]> {
  const by = creator ? `&creator=${encodeURIComponent(creator)}` : "";
  const issues: Issue[] = await api("GET", `/repos/${repo}/issues?state=open&labels=${LABEL}${by}&sort=created&direction=asc&per_page=100`);
  return issues.filter((issue) => issue.pull_request === undefined);
}

const isAbout = (backend: string) => (issue: Issue) => recordedBy(issue.body)[0] === backend;

async function closeIssue({ api, repo }: Target, number: number, comment: string): Promise<void> {
  await api("POST", `/repos/${repo}/issues/${number}/comments`, { body: comment });
  await api("PATCH", `/repos/${repo}/issues/${number}`, { state: "closed", state_reason: "completed" });
}

/**
 * Writes each verdict to GitHub: greens to one pull request, the rest to one issue per backend.
 * Returns the issues GitHub would not take.
 */
export async function file(target: Target, checks: Judged[]): Promise<string[]> {
  const { api, repo, login, runUrl } = target;
  const own = (await openRecords(api, repo)).filter(({ user }) => user.login === login);
  const recordedIn = (check: Due) => own.find(({ body }) => recordedBy(body).includes(`${check.backend} ${check.to}`))?.number;
  const greens = checks.filter(({ status }) => status === "green");
  const fresh = greens.filter((check) => recordedIn(check) === undefined);
  const opened = fresh.length ? await openRecord(target, fresh) : undefined;

  const issues = await openIssues(api, repo, login);
  const refused: string[] = [];
  for (const check of checks) {
    const about = issues.filter(isAbout(check.backend));
    try {
      if (check.status === "green") {
        for (const { number } of about) {
          await closeIssue(target, number, `${check.backend} ${check.to} reads green in [this run](${runUrl}), recorded in #${recordedIn(check) ?? opened}.`);
        }
        continue;
      }
      const issue = issueOf(check, runUrl);
      if (about[0]) await api("PATCH", `/repos/${repo}/issues/${about[0].number}`, issue);
      else await api("POST", `/repos/${repo}/issues`, { ...issue, labels: [LABEL] });
    } catch (error) {
      if (!(error instanceof GitHubError)) throw error;
      refused.push(`the issue on ${check.backend} ${check.to} was not written: ${error.message}`);
    }
  }
  return refused;
}

const ISSUE_VERSION = /^\S+ \S+ (\S+) (?:fails its backend check|could not be checked)$/u;

/** The open issues the record has caught up with: it holds their version or a newer one, or the newest release. */
export function resolved(issues: Issue[], record: PublicRecord, newest: Record<string, Newest>) {
  return issues.flatMap(({ number, title, body }) => {
    const backend = recordedBy(body)[0];
    const recorded = backend ? record[backend]?.version : undefined;
    if (!backend || !recorded) return [];
    const version = title.match(ISSUE_VERSION)?.[1];
    const latestRelease = versionOf(newest[backend]);
    const passed = isVersion(version) && compare(recorded, version) >= 0;
    // A withdrawn release is never checked again, so nothing else would close its issue.
    const current = latestRelease !== undefined && compare(recorded, latestRelease) >= 0;
    return passed || current ? [{ number, backend, recorded }] : [];
  });
}

/** Closes what a run that stopped halfway, or a withdrawn release, left open; returns what GitHub refused. */
export async function closeResolved(target: Target, read: (backend: string) => Promise<string>): Promise<string[]> {
  const { api, repo, login } = target;
  const issues = await openIssues(api, repo, login);
  if (!issues.length) return [];
  const record = await recordAt(api, repo, "main");
  const named = [...new Set(issues.map(({ body }) => recordedBy(body)[0]))].filter((backend) => backend !== undefined && record[backend]);
  const newest = Object.fromEntries(await Promise.all(named.map(async (backend) => [backend, await readNewest(backend as string, read)] as const)));
  const refused: string[] = [];
  for (const { number, backend, recorded } of resolved(issues, record, newest)) {
    try {
      await closeIssue(target, number, `The record holds ${backend} ${recorded}, so this no longer holds.`);
    } catch (error) {
      if (!(error instanceof GitHubError)) throw error;
      refused.push(`#${number} was not closed: ${error.message}`);
    }
  }
  return refused;
}

const MAX_FILES = 100;

/** Why a pull request is not one that changes the public record alone. */
async function foreign(api: Api, repo: string, number: number): Promise<string | undefined> {
  const files: { filename: string; previous_filename?: string }[] = await api("GET", `/repos/${repo}/pulls/${number}/files?per_page=${MAX_FILES}`);
  if (!files.length || files.length >= MAX_FILES) return `it changes ${files.length} files`;
  const isRecord = (path: string) =>
    path === VERSIONS ||
    CHECKED.some((backend) => {
      const prefix = `${RECORDS}/${backend}-`;
      return path.startsWith(prefix) && path.endsWith(".md") && isVersion(path.slice(prefix.length, -".md".length));
    });
  const other = files.flatMap(({ filename, previous_filename: previous }) => [filename, ...(previous ? [previous] : [])]).find((path) => !isRecord(path));
  return other === undefined ? undefined : `it changes ${JSON.stringify(other)}`;
}

type CiReading = "passed" | "failed" | "pending";

async function ciOf({ runs, repo }: Target, sha: string): Promise<CiReading> {
  const listed = await runs("GET", `/repos/${repo}/actions/runs?head_sha=${sha}&event=pull_request&per_page=100`);
  const ci = (listed.workflow_runs as { path: string; status: string; conclusion: string | null; head_sha: string }[]).find((run) => run.path === CI && run.head_sha === sha);
  if (ci?.status !== "completed") return "pending";
  return ci.conclusion === "success" ? "passed" : "failed";
}

type Settled = "merged" | "closed" | "waiting" | { stuck: string };

/** Whether `main` holds a commit the head was not tested with. */
async function isBehind({ api, repo }: Target, sha: string): Promise<boolean> {
  return (await api("GET", `/repos/${repo}/compare/main...${sha}`)).behind_by > 0;
}

async function closeRecord({ api, repo }: Target, pull: Pull, why: string): Promise<Settled> {
  await api("POST", `/repos/${repo}/issues/${pull.number}/comments`, { body: why });
  await api("PATCH", `/repos/${repo}/pulls/${pull.number}`, { state: "closed" });
  await api("DELETE", `/repos/${repo}/git/refs/heads/${pull.head.ref}`);
  return "closed";
}

/**
 * Merges a record whose CI passed; one that no longer holds is closed, so the next run checks its releases again.
 * One whose CI failed before `main` moved is updated once: `updated` holds the head it had.
 */
async function settleOne(target: Target, listed: Pull, updated: Map<number, string>): Promise<Settled> {
  const { api, repo, login } = target;
  if (listed.user.login !== login) return { stuck: `it was opened by ${listed.user.login}` };
  const pull: Pull = await api("GET", `/repos/${repo}/pulls/${listed.number}`);
  const replayed = recordedBy(pull.body).find((check) => REPLAY_ONLY.includes(check.split(" ")[0] as string));
  if (replayed) return closeRecord(target, pull, `The check of ${replayed.split(" ")[0]} does not run the release here, so this is not merged. The next run checks the other releases again.`);
  const other = await foreign(api, repo, pull.number);
  if (other) return { stuck: other };
  if (pull.mergeable === false) return closeRecord(target, pull, "The record moved since, so this no longer applies. The next run checks these releases again.");
  // GitHub answers an update before the branch moves.
  if (updated.get(pull.number) === pull.head.sha) return "waiting";
  const ci = await ciOf(target, pull.head.sha);
  if (ci === "pending" || pull.mergeable == null) return "waiting";
  if (ci === "failed") {
    if (updated.has(pull.number) || !(await isBehind(target, pull.head.sha))) return { stuck: "its CI failed" };
    try {
      await api("PUT", `/repos/${repo}/pulls/${pull.number}/update-branch`, { expected_head_sha: pull.head.sha });
    } catch (error) {
      if (error instanceof GitHubError) return { stuck: `its CI failed, and its branch could not be updated: ${error.message}` };
      throw error;
    }
    updated.set(pull.number, pull.head.sha);
    console.log(`#${pull.number}: its CI failed and main has moved since, so its branch is updated`);
    return "waiting";
  }
  const recorded = recordedBy(pull.body);
  try {
    await api("PUT", `/repos/${repo}/pulls/${pull.number}/merge`, {
      sha: pull.head.sha,
      merge_method: "squash",
      commit_title: `✅ (probe): Record ${recorded.length > 2 ? `${recorded.length} backend checks` : recorded.join(" and ")} (#${pull.number})`,
      commit_message: "",
    });
  } catch (error) {
    // 405: not mergeable now; 409: the head moved.
    if (error instanceof GitHubError && [405, 409].includes(error.status)) return "waiting";
    throw error;
  }
  return "merged";
}

/** Settles every open record until none waits on CI or `waitMs` has passed, and returns what is left for the next run. */
export async function settleRecords(target: Target, waitMs: number, pollMs = 30_000): Promise<string[]> {
  const deadline = Date.now() + waitMs;
  const updated = new Map<number, string>();
  for (;;) {
    const stuck: string[] = [];
    const waiting: number[] = [];
    for (const pull of await openRecords(target.api, target.repo)) {
      const settled = await settleOne(target, pull, updated);
      if (settled === "waiting") waiting.push(pull.number);
      else if (typeof settled === "object") stuck.push(`#${pull.number} is not merged: ${settled.stuck}`);
      else console.log(`#${pull.number}: ${settled}`);
    }
    if (!waiting.length) return stuck;
    if (Date.now() + pollMs > deadline) return [...stuck, ...waiting.map((number) => `#${number} still waits on its CI or on GitHub's reading of its conflicts`)];
    await Bun.sleep(pollMs);
  }
}

const setting = (name: string): string => {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is not set`);
  return value;
};

/** A workflow command reads to the end of its line. */
const annotate = (level: "error" | "warning", text: string) => console.log(`::${level}::${text.replace(/[\r\n]+/g, " ")}`);

async function planMain(only: string): Promise<number> {
  if (only && !CHECKED.includes(only)) throw new Error(`no check of ${JSON.stringify(only)} runs here; pass one of ${CHECKED.join(", ")}`);
  const [repo, token] = [setting("GITHUB_REPOSITORY"), setting("GH_TOKEN")];
  const path = join(ROOT, VERSIONS);
  const record = existsSync(path) ? parseRecord(readFileSync(path, "utf8")) : {};
  const readings = await Promise.all(CHECKED.map(async (backend) => [backend, await readNewest(backend, (name) => newestOf(name, token))] as const));
  const pulls = await openRecords(github(token), repo);
  const planned = planOf(Object.fromEntries(readings), record, pulls.flatMap(({ body }) => recordedBy(body)));
  const due = planned.due.filter(({ backend }) => !only || backend === only);
  for (const line of planned.unread) annotate("warning", line);
  for (const { backend, from, to } of due) console.log(`due: ${backend} ${from} → ${to}`);
  const issues = await openIssues(github(token), repo);
  const settle = due.length > 0 || pulls.length > 0 || resolved(issues, record, Object.fromEntries(readings)).length > 0;
  appendFileSync(setting("GITHUB_OUTPUT"), `due=${JSON.stringify(due)}\nsettle=${settle}\n`);
  return planned.unread.length && !settle ? 1 : 0;
}

/** Under the hour an app's token lasts. */
const CI_WAIT_MS = 45 * 60_000;

async function settleMain(reports: string): Promise<number> {
  const [server, repo, run] = [setting("GITHUB_SERVER_URL"), setting("GITHUB_REPOSITORY"), setting("GITHUB_RUN_ID")];
  const target: Target = {
    api: github(setting("APP_TOKEN")),
    runs: github(setting("GH_TOKEN")),
    repo,
    login: `${setting("APP_SLUG")}[bot]`,
    runUrl: `${server}/${repo}/actions/runs/${run}`,
    runKey: `${run}-${setting("GITHUB_RUN_ATTEMPT")}`,
    today: new Date().toISOString().slice(0, 10),
  };
  const checks = parseDue(setting("DUE")).map((due) => judge(due, readReport(reports, due)));
  for (const { backend, to, verdict, refused } of checks) console.log(`${backend} ${to}: ${refused ?? verdict}`);
  const refused = await file(target, checks);
  const stuck = [...refused, ...(await settleRecords(target, CI_WAIT_MS))];
  stuck.push(...(await closeResolved(target, (backend) => newestOf(backend, setting("GH_TOKEN")))));
  for (const line of stuck) annotate("error", line);
  return stuck.length ? 1 : 0;
}

if (import.meta.main) {
  const [verb, argument = ""] = process.argv.slice(2);
  if (verb === "plan") process.exit(await planMain(argument));
  if (verb === "settle" && argument) process.exit(await settleMain(argument));
  console.error("usage: check-releases.ts plan [backend]\n       check-releases.ts settle <reports directory>");
  process.exit(2);
}
