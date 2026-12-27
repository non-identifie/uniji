// The check of the installed OpenUsage app: the shape of what its command reads.

import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import { VERSIONS, parseVersions } from "./backend-versions.ts";
import { type Exec, ROOT, type Status, cell, exec, tail } from "./release-check.ts";

export type Shape = Record<string, string[]>;

export function shapeLines(shape: Shape): string[] {
  return Object.entries(shape)
    .flatMap(([provider, lines]) => (lines.length ? lines.map((line) => `${provider} ${line}`) : [provider]))
    .sort();
}

export function judgeShape(from: string[] | undefined, to: string[]): { status: Status; added: string[]; removed: string[] } {
  if (!to.length) return { status: "unchecked", added: [], removed: [] };
  const added = from ? to.filter((line) => !from.includes(line)) : [];
  const removed = from ? from.filter((line) => !to.includes(line)) : [];
  return { status: removed.length ? "red" : "green", added, removed };
}

const VERDICT: Record<Status, string> = { green: "✅ green", red: "❌ red", unchecked: "⚠️ not checked" };

export function assembleOpenUsageReport(input: {
  from: string | undefined;
  to: string;
  shape?: Shape;
  judged: ReturnType<typeof judgeShape>;
  error?: string;
  /** A `from` with no accepted shape to diff against. */
  unaccepted?: boolean;
}): { markdown: string; status: Status } {
  const { judged, error } = input;
  const status: Status = error ? "unchecked" : judged.status;
  const runRow = error ? `| run | ❌ | ${cell(error)} |` : "| run | ✅ | |";
  const shapeRow = error
    ? "| shape | ❌ absent | |"
    : judged.status === "unchecked"
      ? "| shape | ❌ absent | the command read no provider |"
      : `| shape | ${judged.removed.length ? "❌" : "✅"} | ${judged.removed.length} removed, ${judged.added.length} added |`;
  const changes = [...judged.removed.map((line) => `- ${line}`), ...judged.added.map((line) => `+ ${line}`)];
  const markdown = [
    `# openusage ${input.from ?? "none"} → ${input.to}   ${VERDICT[status]}`,
    "",
    "## Read",
    "",
    "| Case | Result | Detail |",
    "| --- | --- | --- |",
    runRow,
    shapeRow,
    "",
    "## Changes",
    "",
    "```diff",
    changes.join("\n") || (input.unaccepted ? `(no accepted shape for ${input.from}, nothing to diff)` : "(no change)"),
    "```",
    "",
    "## Shape",
    "",
    "```json",
    JSON.stringify(input.shape ?? {}, null, 2),
    "```",
    "",
  ].join("\n");
  return { markdown, status };
}

export function shapeOfRecord(record: string): Shape | undefined {
  const block = record.split("\n## Shape\n")[1]?.match(/```json\n([\s\S]*?)\n```/)?.[1];
  return block ? (JSON.parse(block) as Shape) : undefined;
}

function acceptedShape(root: string, from: string | undefined): Shape | undefined {
  const versions = join(root, VERSIONS);
  if (!from || !existsSync(versions)) return undefined;
  const entry = parseVersions(readFileSync(versions, "utf8")).openusage;
  if (!entry || entry.version !== from || !existsSync(join(root, entry.record))) return undefined;
  return shapeOfRecord(readFileSync(join(root, entry.record), "utf8"));
}

export async function runOpenUsageCheck(
  options: { from?: string; to: string; outDir: string; root?: string },
  run: Exec = exec,
): Promise<{ markdown: string; status: Status; path: string }> {
  const { from, to, outDir } = options;
  const accepted = acceptedShape(options.root ?? ROOT, from);
  const read = await run(["cargo", "run", "--quiet", "-p", "uniji-probe", "--example", "openusage-shape"], { cwd: ROOT });
  const report = (() => {
    if (read.code !== 0) {
      return assembleOpenUsageReport({ from, to, judged: judgeShape(undefined, []), error: tail(read.stderr || read.stdout, 20) });
    }
    const shape = (JSON.parse(read.stdout) as { providers: Shape }).providers;
    const judged = judgeShape(accepted && shapeLines(accepted), shapeLines(shape));
    return assembleOpenUsageReport({ from, to, shape, judged, unaccepted: from !== undefined && !accepted });
  })();
  mkdirSync(outDir, { recursive: true });
  const path = join(outDir, `openusage-${to}.md`);
  writeFileSync(path, report.markdown);
  return { ...report, path };
}
