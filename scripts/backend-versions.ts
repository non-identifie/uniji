// The version of each backend a green check read, and the record that backs it.

import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import { configuredBaseline, isAdapter } from "./adapter-check.ts";
import { type Status, exitCode } from "./release-check.ts";

export const VERSIONS = "docs/backends/versions.toml";
const RECORDS = "docs/backends/checks";

export type Source = "npm" | "brew" | "brew-cask" | "git" | "mise" | "app";

export type Entry = {
  version: string;
  checked: string;
  record: string;
  source: Source;
  installed: string;
};

const KEYS = ["version", "checked", "record", "source", "installed"] as const;

const HEADER = [
  "# The version of each backend a green `just backend-check … --accept` read, and the",
  "# record that backs it. Written by `--accept`, or copied from the public repository's record.",
].join("\n");

const DROPPED = new Set(["Protocol diff", "Contract diff", "Source diff", "Release notes", "Probe output", "Live dashboard"]);

export function parseVersions(toml: string): Record<string, Entry> {
  return Bun.TOML.parse(toml) as Record<string, Entry>;
}

export function formatVersions(entries: Record<string, Entry>): string {
  const tables = Object.keys(entries)
    .sort()
    .map((backend) => {
      const entry = entries[backend] as Entry;
      return [`[${backend}]`, ...KEYS.map((key) => `${key} = ${JSON.stringify(entry[key])}`)].join("\n");
    });
  return `${[HEADER, ...tables].join("\n\n")}\n`;
}

export function recordOf(report: string): string {
  const kept: string[] = [];
  let dropping = false;
  for (const line of report.split("\n")) {
    const heading = line.match(/^## (.+)$/)?.[1];
    if (heading !== undefined) dropping = DROPPED.has(heading.trim());
    if (!dropping) kept.push(line);
  }
  const [title = "", ...rest] = kept;
  return `${[title.replace(/\s+/g, " "), ...rest].join("\n").trimEnd()}\n`;
}

export function verdictOf(record: string): { backend: string; from: string; to: string; green: boolean } | undefined {
  const title = record.split("\n", 1)[0]?.match(/^# (\S+) (\S+) → (\S+)\s+(.+)$/);
  if (!title) return undefined;
  const [, backend, from, to, verdict] = title as unknown as [string, string, string, string, string];
  return { backend, from, to, green: verdict.startsWith("✅") };
}

const readEntries = (root: string) => {
  const path = join(root, VERSIONS);
  return existsSync(path) ? parseVersions(readFileSync(path, "utf8")) : {};
};

export const supported = (root: string, backend: string): string | undefined => readEntries(root)[backend]?.version;

export function accept(input: {
  root: string;
  backend: string;
  report: string;
  entry: Pick<Entry, "source" | "installed">;
  today: string;
}): Entry {
  const record = recordOf(input.report);
  const verdict = verdictOf(record);
  if (!verdict?.green || verdict.backend !== input.backend) {
    throw new Error(`not accepted: the report for ${input.backend} does not read green`);
  }
  const entries = readEntries(input.root);
  const previous = entries[input.backend]?.record;
  const path = `${RECORDS}/${input.backend}-${verdict.to}.md`;
  mkdirSync(join(input.root, RECORDS), { recursive: true });
  if (previous && previous !== path) rmSync(join(input.root, previous), { force: true });
  writeFileSync(join(input.root, path), record);
  const entry: Entry = { version: verdict.to, checked: input.today, record: path, ...input.entry };
  writeFileSync(join(input.root, VERSIONS), formatVersions({ ...entries, [input.backend]: entry }));
  return entry;
}

export function unbacked(root: string): string[] {
  return Object.entries(readEntries(root)).flatMap(([backend, entry]) => {
    const path = join(root, entry.record);
    if (!existsSync(path)) return [`${backend} ${entry.version}: no record at ${entry.record}`];
    const verdict = verdictOf(readFileSync(path, "utf8"));
    if (!verdict) return [`${backend} ${entry.version}: ${entry.record} has no verdict line`];
    if (verdict.backend !== backend || verdict.to !== entry.version) {
      return [`${backend} ${entry.version}: ${entry.record} records ${verdict.backend} ${verdict.to}`];
    }
    return verdict.green ? [] : [`${backend} ${entry.version}: ${entry.record} does not read green`];
  });
}

const readsConfig = (backend: string) => `bun scripts/backend-versions.ts installed ${backend}`;

export const SOURCES: Record<string, Pick<Entry, "source" | "installed">> = {
  paseo: { source: "brew-cask", installed: "paseo --version" },
  hydra: { source: "mise", installed: "mise ls npm:@hydra-acp/cli" },
  hermes: { source: "git", installed: "hermes --version" },
  opencode: { source: "brew", installed: "opencode --version" },
  orca: { source: "brew-cask", installed: "orca --version" },
  "claude-agent-acp": { source: "npm", installed: readsConfig("claude-agent-acp") },
  "codex-acp": { source: "npm", installed: readsConfig("codex-acp") },
  "hydra-ahp": { source: "mise", installed: "mise ls npm:@hydra-acp/ahp" },
  "vscode-ahp": { source: "brew-cask", installed: "code --version" },
  openusage: { source: "app", installed: "defaults read /Applications/OpenUsage.app/Contents/Info CFBundleShortVersionString" },
};

export function acceptReport(input: {
  root: string;
  backend: string;
  report: { markdown: string; status: Status };
  today: string;
}): { code: number; message: string } {
  const { backend, report } = input;
  const source = SOURCES[backend];
  if (report.status !== "green" || !source) {
    return { code: report.status === "green" ? 2 : exitCode(report.status), message: `not accepted: ${backend} read ${report.status}` };
  }
  const entry = accept({ root: input.root, backend, report: report.markdown, entry: source, today: input.today });
  return { code: 0, message: `accepted ${backend} ${entry.version} into ${VERSIONS}` };
}

export const today = () => new Date().toLocaleDateString("sv");

/** The first version the backend's install command prints, or the configured adapter's. */
export async function installed(backend: string): Promise<string | undefined> {
  if (isAdapter(backend)) return configuredBaseline(backend);
  const command = SOURCES[backend]?.installed;
  if (!command) return undefined;
  const run = Bun.spawn(["sh", "-c", command], { stdout: "pipe", stderr: "ignore" });
  const out = await new Response(run.stdout).text();
  return (await run.exited) === 0 ? out.match(/\d+\.\d+\.\d+(-[\w.]+)?/)?.[0] : undefined;
}

if (import.meta.main) {
  const [verb, backend] = process.argv.slice(2);
  if (verb !== "installed" || !backend) {
    console.error("usage: backend-versions.ts installed <backend>");
    process.exit(2);
  }
  const version = await installed(backend);
  if (!version) {
    console.error(`no installed version of ${backend} is readable`);
    process.exit(1);
  }
  console.log(version);
}
