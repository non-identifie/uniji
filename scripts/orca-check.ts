// Orca's release: staging its app, and the calls and schemas its translator depends on.

import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join, posix } from "node:path";

import { type Exec, ROOT, cell, compare, required, stageFresh, tail } from "./release-check.ts";

const REPO = "stablyai/orca";
const CRATE = join(ROOT, "crates/uniji-orca/src");
/** Neither the fake host nor the live tests are what the translator sends. */
const NOT_SENT = ["testing.rs", "live.rs"];
const PROTOCOL_FILE = "src/shared/remote-runtime/protocol/protocol-version.ts";
const CATALOG_DIR = "src/shared/rpc-contract";
const CATALOG = `${CATALOG_DIR}/rpc-params-catalog.generated.ts`;

const MAC_ARCHIVES: Record<string, (version: string) => string> = {
  arm64: (version) => `Orca-${version}-arm64-mac.zip`,
  x64: (version) => `Orca-${version}-mac.zip`,
};

export function appAsset(version: string, platform: string, arch: string) {
  const archive = MAC_ARCHIVES[arch];
  if (platform !== "darwin" || !archive) throw new Error(`no Orca app archive is known for ${platform}/${arch}`);
  const name = archive(version);
  return {
    name,
    extract: (dir: string) => ["unzip", "-q", "-o", join(dir, name), "-d", dir],
    bin: (dir: string) => join(dir, "Orca.app/Contents/Resources/bin/orca"),
  };
}

/** The app's own `orca` CLI, which runs `orca serve` on orcad when `ORCA_SERVE_RUNTIME=orcad`. */
export async function stageApp(run: Exec, version: string, dir: string): Promise<string> {
  const asset = appAsset(version, process.platform, process.arch);
  const bin = asset.bin(dir);
  if (existsSync(bin)) return bin;
  await stageFresh(
    dir,
    async () => {
      const downloaded = await run([
        "gh", "release", "download", `v${version}`, "--repo", REPO, "--pattern", asset.name, "--dir", dir,
      ]);
      return downloaded.code === 0 ? run(asset.extract(dir)) : downloaded;
    },
    `gh release download v${version} from ${REPO}`,
  );
  return bin;
}

/** Orca tags about daily, with hundreds of commits each, so the notes are the releases' pages. */
export function releasePages(tags: string[], from: string, to: string): string {
  return tags
    .map((tag) => tag.trim().match(/^v(\d+\.\d+\.\d+)$/)?.[1])
    .filter((version): version is string => version !== undefined)
    .filter((version) => compare(version, from) > 0 && compare(version, to) <= 0)
    .sort(compare)
    .map((version) => `- https://github.com/${REPO}/releases/tag/v${version}`)
    .join("\n");
}

export async function orcaNotes(run: Exec, clone: string, from: string, to: string): Promise<string> {
  const tags = await required(run, ["git", "-C", clone, "tag", "--list", "v*"], "git tag");
  return releasePages(tags.split("\n"), from, to);
}

export type Translator = {
  protocols: [number, number];
  clientProtocol: number;
  capabilities: string[];
  methods: string[];
};

export function readTranslator(sources: Record<string, string>): Translator {
  const version = sources["version.rs"] ?? "";
  const range = version.match(/PROTOCOL_VERSIONS: RangeInclusive<u64> = (\d+)\.\.=(\d+);/);
  const client = version.match(/CLIENT_PROTOCOL_VERSION: u64 = (\d+);/);
  const required = version.match(/REQUIRED_HOST_CAPABILITIES: &\[\(&str, &str\)\] = &\[([\s\S]*?)\n\];/);
  if (!range || !client || !required) throw new Error("crates/uniji-orca/src/version.rs no longer reads as expected");
  const capabilities = [...(required[1] ?? "").matchAll(/\(\s*"([^"]+)",/g)].map((found) => found[1] as string);
  const methods = new Set<string>();
  for (const [file, text] of Object.entries(sources)) {
    if (NOT_SENT.includes(file)) continue;
    for (const found of text.matchAll(/"(agentSession[A-Za-z]*\.[A-Za-z]+)"/g)) methods.add(found[1] as string);
  }
  return {
    protocols: [Number(range[1]), Number(range[2])],
    clientProtocol: Number(client[1]),
    capabilities,
    methods: [...methods].sort(),
  };
}

function translatorSources(): Record<string, string> {
  const sources: Record<string, string> = {};
  for (const file of readdirSync(CRATE)) if (file.endsWith(".rs")) sources[file] = readFileSync(join(CRATE, file), "utf8");
  return sources;
}

/** `file` is absent for a method that takes no params, which the catalog names `null`. */
export type Params = { schema: string; file?: string };

export type Host = {
  protocol?: number;
  minClient?: number;
  params: Map<string, Params>;
};

const constant = (text: string, name: string) => {
  const found = text.match(new RegExp(`export const ${name} = (\\d+)`));
  return found ? Number(found[1]) : undefined;
};

const moduleFile = (specifier: string) => {
  const path = posix.normalize(posix.join(CATALOG_DIR, specifier));
  return path.endsWith(".ts") ? path : `${path}.ts`;
};

/** `catalog` is Orca's generated `RPC_PARAMS_BY_METHOD`, each method naming an imported Zod schema. */
export function readHost(protocolFile: string, catalog: string): Host {
  const modules = new Map<string, string>();
  for (const found of catalog.matchAll(/import\s+(?:type\s+)?\{([^}]*)\}\s+from\s+'([^']+)'/g)) {
    for (const name of (found[1] ?? "").split(",")) {
      const local = name.trim().split(/\s+as\s+/).pop();
      if (local) modules.set(local, moduleFile(found[2] as string));
    }
  }
  const params = new Map<string, Params>();
  for (const found of catalog.matchAll(/^\s+'([^']+)': ([A-Za-z_$][\w$]*),?$/gm)) {
    const schema = found[2] as string;
    params.set(found[1] as string, schema === "null" ? { schema } : { schema, file: modules.get(schema) ?? CATALOG });
  }
  return {
    protocol: constant(protocolFile, "RUNTIME_PROTOCOL_VERSION"),
    minClient: constant(protocolFile, "MIN_COMPATIBLE_RUNTIME_CLIENT_VERSION"),
    params,
  };
}

type Side = { version: string; host: Host; offers: Map<string, boolean> };

async function readSide(run: Exec, clone: string, version: string, capabilities: string[]): Promise<Side> {
  const tag = `v${version}`;
  // A file the tag lacks reads empty; `git show` alone cannot tell that from a failure.
  const show = async (path: string) => {
    const listed = await required(run, ["git", "-C", clone, "ls-tree", "--name-only", tag, "--", path], `git ls-tree ${tag}`);
    return listed.trim() ? required(run, ["git", "-C", clone, "show", `${tag}:${path}`], `git show ${tag}:${path}`) : "";
  };
  const host = readHost(await show(PROTOCOL_FILE), await show(CATALOG));
  const offers = new Map<string, boolean>();
  for (const capability of capabilities) {
    const found = await run(["git", "-C", clone, "grep", "-q", "-F", `'${capability}'`, tag, "--", "src"]);
    // 1 is no match.
    if (found.code > 1) throw new Error(`git grep ${tag} failed:\n${tail(found.stderr, 40)}`);
    offers.set(capability, found.code === 0);
  }
  return { version, host, offers };
}

const mark = (ok: boolean) => (ok ? "✅" : "❌");
const shown = (value: number | undefined) => (value === undefined ? "absent" : String(value));

function paramsRow(method: string, before: Params | undefined, after: Params | undefined): string {
  if (!after) return `| \`${method}\` | ❌ absent | ${before ? `was \`${before.schema}\`` : ""} |`;
  const moved = before !== undefined && (before.schema !== after.schema || before.file !== after.file);
  const was = moved ? ` (was \`${before.schema}\` in \`${before.file}\`)` : "";
  return `| \`${method}\` | \`${after.schema}\`${cell(was)} | ${after.file ? `\`${after.file}\`` : ""} |`;
}

export function wireSection(translator: Translator, from: Side, to: Side): string {
  const [low, high] = translator.protocols;
  const speaks = (protocol?: number) => protocol !== undefined && protocol >= low && protocol <= high;
  const admits = (minimum?: number) => minimum === undefined || minimum <= translator.clientProtocol;
  return [
    "## Wire",
    "",
    `The translator speaks runtime protocol ${low} to ${high}, as a client at ${translator.clientProtocol}.`,
    "",
    `| Constant | ${from.version} | ${to.version} |`,
    "| --- | --- | --- |",
    `| \`RUNTIME_PROTOCOL_VERSION\` | ${shown(from.host.protocol)} | ${mark(speaks(to.host.protocol))} ${shown(to.host.protocol)} |`,
    `| \`MIN_COMPATIBLE_RUNTIME_CLIENT_VERSION\` | ${shown(from.host.minClient)} | ${mark(admits(to.host.minClient))} ${shown(to.host.minClient)} |`,
    "",
    `| Required host capability | ${from.version} | ${to.version} |`,
    "| --- | --- | --- |",
    ...translator.capabilities.map(
      (capability) => `| \`${capability}\` | ${mark(from.offers.get(capability) === true)} | ${mark(to.offers.get(capability) === true)} |`,
    ),
    "",
    `| Method the translator calls | Params at ${to.version} | Declared in |`,
    "| --- | --- | --- |",
    ...translator.methods.map((method) => paramsRow(method, from.host.params.get(method), to.host.params.get(method))),
    "",
  ].join("\n");
}

/** The protocol diff reads the protocol constants and the file declaring each called method's params. */
export async function orcaWire(run: Exec, clone: string, from: string, to: string) {
  const translator = readTranslator(translatorSources());
  const before = await readSide(run, clone, from, translator.capabilities);
  const after = await readSide(run, clone, to, translator.capabilities);
  const surface = new Set([PROTOCOL_FILE]);
  for (const side of [before, after])
    for (const method of translator.methods) {
      const file = side.host.params.get(method)?.file;
      if (file) surface.add(file);
    }
  return { section: wireSection(translator, before, after), surface: [...surface].sort() };
}
