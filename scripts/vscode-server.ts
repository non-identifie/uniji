// VS Code's server, staged from its update service for the agent host's check.

import { existsSync } from "node:fs";
import { join } from "node:path";

import { type Exec, compare, stageFresh } from "./release-check.ts";

const UPDATES = "https://update.code.visualstudio.com";
const ARCHES = ["arm64", "x64"];
const SYSTEMS: Record<string, (archive: string, dir: string) => string[]> = {
  darwin: (archive, dir) => ["unzip", "-q", "-o", archive, "-d", dir],
  linux: (archive, dir) => ["tar", "-xzf", archive, "-C", dir],
};

const archiveIn = (dir: string) => join(dir, "server.archive");

export function serverAsset(version: string, platform: string, arch: string) {
  const extract = SYSTEMS[platform];
  if (!extract || !ARCHES.includes(arch)) throw new Error(`no VS Code server is known for ${platform}/${arch}`);
  const name = `server-${platform}-${arch}`;
  return {
    url: `${UPDATES}/${version}/${name}/stable`,
    extract: (dir: string) => extract(archiveIn(dir), dir),
    bin: (dir: string) => join(dir, `vscode-${name}`, "bin/code-server"),
  };
}

/** `code agent host` always runs the newest server, so a named version is staged and run directly. */
export async function stageServer(run: Exec, version: string, dir: string): Promise<string> {
  const asset = serverAsset(version, process.platform, process.arch);
  const bin = asset.bin(dir);
  if (existsSync(bin)) return bin;
  await stageFresh(
    dir,
    async () => {
      const downloaded = await run(["curl", "-fsSL", "--retry", "3", "-o", archiveIn(dir), asset.url]);
      return downloaded.code === 0 ? run(asset.extract(dir)) : downloaded;
    },
    `downloading ${asset.url}`,
  );
  return bin;
}

export function newestOfReleases(versions: string[]): string {
  if (!versions.length) throw new Error("the VS Code update service lists no release");
  return versions.reduce((newest, version) => (compare(version, newest) > 0 ? version : newest));
}

export async function newestServer(): Promise<string> {
  const listed = await fetch(`${UPDATES}/api/releases/stable`, { signal: AbortSignal.timeout(30_000) });
  if (!listed.ok) throw new Error(`the VS Code update service answered ${listed.status}`);
  return newestOfReleases(await listed.json());
}

export const notesUrl = (version: string) => `https://code.visualstudio.com/updates/v${version.split(".").slice(0, 2).join("_")}`;
