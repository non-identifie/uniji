// The live step of the Hermes check.

import { accessSync, constants, readFileSync } from "node:fs";
import { join } from "node:path";

import { cell } from "./release-check.ts";

export type Relay = { mode: string; state: string };

export type Dashboard = { url: string; username: string; passwordFile: string; relay: Relay } | { skipped: string };

export type LiveSession = {
  session?: string;
  title?: string;
  bot?: boolean;
  user?: number;
  agent?: number;
  tool?: number;
  ok: boolean;
  detail: string;
};

export type Live =
  | { skipped: string }
  | { url: string; relay: Relay; sessions: LiveSession[]; unchecked?: string };

const DEFAULT_URL = "http://127.0.0.1:9119";
const STATUS_TIMEOUT_MS = 5_000;

/** The dashboard origin, read as `uniji_hermes::login::dashboard_url` reads an address. */
export function dashboardOrigin(address: string): string {
  const trimmed = address.trim().replace(/^hermes\+/, "").replace(/\/+$/, "");
  const schemed = trimmed.match(/^([a-z]+):\/\/(?:[^@/]*@)?(.*)$/);
  if (schemed) return `${schemed[1]}://${schemed[1] === "https" ? schemed[2]?.replace(/:443$/, "") : schemed[2]}`;
  const port = trimmed.split(":")[1];
  return port && port !== "443" ? `http://${trimmed}` : `https://${trimmed.split(":")[0]}`;
}

export function envFileValue(text: string, key: string): string | undefined {
  for (const line of text.split("\n")) {
    const found = line.match(/^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$/);
    if (found?.[1] !== key) continue;
    const value = (found[2] ?? "").trim().replace(/^(['"])(.*)\1$/, "$2");
    return value || undefined;
  }
  return undefined;
}

function hermesEnvUsername(path: string): string | undefined {
  try {
    return envFileValue(readFileSync(path, "utf8"), "HERMES_DASHBOARD_BASIC_AUTH_USERNAME");
  } catch {
    return undefined;
  }
}

/** The `hermes` instance's dashboard and login, from the variables `lifecycle/uniji-service.local` reads. */
export async function resolveDashboard(input: {
  env: Record<string, string | undefined>;
  home: string;
  fetch?: (url: string, init?: RequestInit) => Promise<Response>;
}): Promise<Dashboard> {
  const { env, home } = input;
  const url = dashboardOrigin(env.UNIJI_HERMES_URL || DEFAULT_URL);
  const username =
    env.UNIJI_HERMES_USERNAME ||
    env.HERMES_DASHBOARD_BASIC_AUTH_USERNAME ||
    hermesEnvUsername(join(home, ".hermes/.env"));
  if (!username) {
    return {
      skipped: "no dashboard username: UNIJI_HERMES_USERNAME, HERMES_DASHBOARD_BASIC_AUTH_USERNAME and ~/.hermes/.env name none",
    };
  }
  const passwordFile = env.UNIJI_HERMES_PASSWORD_FILE || join(home, ".config/uniji/hermes-password");
  try {
    accessSync(passwordFile, constants.R_OK);
  } catch {
    return { skipped: `no readable dashboard password at ${passwordFile}` };
  }
  let status: { session_relay?: { mode?: unknown; state?: unknown } };
  try {
    const answer = await (input.fetch ?? fetch)(`${url}/api/status`, {
      signal: AbortSignal.timeout(STATUS_TIMEOUT_MS),
    });
    if (!answer.ok) return { skipped: `${url}/api/status answered ${answer.status}` };
    status = await answer.json();
  } catch (error) {
    return { skipped: `no dashboard answered at ${url}: ${error instanceof Error ? error.message : error}` };
  }
  const relay = status?.session_relay;
  return {
    url,
    username,
    passwordFile,
    relay: { mode: String(relay?.mode ?? "not reported"), state: String(relay?.state ?? "not reported") },
  };
}

export function parseLive(jsonl: string): LiveSession[] {
  return jsonl
    .split("\n")
    .filter((line) => line.trim())
    .map((line) => {
      try {
        const read = JSON.parse(line);
        return { ...read, ok: read.ok === true, detail: String(read.detail ?? "") };
      } catch {
        return { ok: false, detail: `an unreadable reading: ${line.slice(0, 80)}` };
      }
    });
}

export const liveOk = (live: Live | undefined) =>
  live === undefined || "skipped" in live || (live.unchecked === undefined && live.sessions.every((s) => s.ok));

export const liveVerdict = (live: Live) =>
  "skipped" in live ? "live skipped" : liveOk(live) ? "live green" : "live red";

export function liveSection(live: Live): string[] {
  if ("skipped" in live) return ["## Live dashboard", "", `Skipped: ${live.skipped}.`, ""];
  const lane = `Read-only against ${live.url}; \`/api/status\` names the \`${live.relay.mode}\` lane, \`${live.relay.state}\`.`;
  if (live.unchecked !== undefined) {
    return ["## Live dashboard", "", lane, "", "The probe wrote no reading:", "", "```text", live.unchecked.trimEnd() || "(none)", "```", ""];
  }
  const count = (n: number | undefined) => (n === undefined ? "" : String(n));
  const rows = live.sessions.map((s) => {
    const name = s.title || s.session || "(no session)";
    const kind = s.session === undefined ? "" : s.bot ? "bot" : "session";
    const result = s.ok ? "✅" : `❌ ${cell(s.detail)}`;
    return `| ${cell(name)} | ${kind} | ${count(s.user)} | ${count(s.agent)} | ${count(s.tool)} | ${result} |`;
  });
  return [
    "## Live dashboard",
    "",
    lane,
    "",
    "| Session | Kind | User | Agent | Tool | Result |",
    "| --- | --- | --- | --- | --- | --- |",
    ...(rows.length ? rows : ["| (none listed) | | | | | ✅ |"]),
    "",
  ];
}
