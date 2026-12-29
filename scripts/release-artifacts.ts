// Build the release tarballs (`uniji` with `uniji-translator`, and `uniji-github` apart; signed and notarized on macOS)
// and their checksums under
// `target/release-artifacts/<version>/`. `bun scripts/release-artifacts.ts <version> [--sha <sha>]` runs every
// stage for every target on one machine; the release workflow runs one stage per job:
// `<version> stage <target>`, `<version> sign`, `<version> pack`, `<version> publish <notes-file>`.
// `--sha` is the commit `uniji --version` names, HEAD's by default.

import { chmodSync, copyFileSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { gunzipSync } from "node:zlib";

import { appleSigning, type Ready, signAndNotarize, type Signing, signingReady } from "./release-sign.ts";

export const TARGETS = ["aarch64-apple-darwin", "x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"] as const;
export type Target = (typeof TARGETS)[number];
const isMacos = (target: Target) => target.endsWith("-apple-darwin");

export const RELEASES = "non-identifie/uniji";
export const GENERATED = {
  "completions/uniji.bash": ["completions", "bash"],
  "completions/_uniji": ["completions", "zsh"],
  "completions/uniji.fish": ["completions", "fish"],
  "man/uniji.1": ["man"],
} as const;
export type Generated = keyof typeof GENERATED;

/** What a release packs for each target, one tarball a package. */
export const PACKAGES = {
  uniji: { binaries: ["uniji", "uniji-translator"], scripts: ["lifecycle/uniji-service"], generated: GENERATED },
  "uniji-github": { binaries: ["uniji-github"], scripts: [], generated: {} },
} as const satisfies Record<string, { binaries: readonly string[]; scripts: readonly string[]; generated: Record<string, readonly string[]> }>;
export type Package = keyof typeof PACKAGES;
export type Binary = (typeof PACKAGES)[Package]["binaries"][number];
export const PACKAGE_NAMES = Object.keys(PACKAGES) as Package[];
export const binariesOf = (name: Package): readonly Binary[] => PACKAGES[name].binaries;
export const membersOf = (name: Package): string[] => {
  const { binaries, scripts, generated } = PACKAGES[name];
  return [...binaries, ...scripts, ...Object.keys(generated)];
};

export type Ops = {
  isDirty(): boolean;
  // Runs the host's own `uniji` build: a foreign target's binary cannot print its completions.
  generate(args: readonly string[]): string;
  buildBinary(target: Target, binary: Binary): string;
  signing: Signing;
};

export function workspaceVersion(cargoToml: string): string {
  const section = /^\[workspace\.package\]\n([\s\S]*?)(?=^\[|$(?![\s\S]))/m.exec(cargoToml)?.[1] ?? "";
  const version = /^version\s*=\s*"([^"]+)"/m.exec(section)?.[1];
  if (!version) throw new Error("Cargo.toml has no [workspace.package] version");
  return version;
}

export function assertReleasable(version: string, workspace: string, dirty: boolean): void {
  if (!/^0\.\d+\.\d+$/.test(version)) throw new Error(`"${version}" is not a 0.x version`);
  if (version !== workspace) throw new Error(`version ${version} differs from the workspace's ${workspace}`);
  if (dirty) throw new Error("the working tree is dirty; commit or discard changes first");
}

export function binaryTriple(bytes: Uint8Array): Target {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const isElf = bytes.length > 19 && view.getUint32(0, false) === 0x7f454c46 && bytes[4] === 2 && bytes[5] === 1;
  if (isElf) {
    const machine = view.getUint16(18, true);
    if (machine === 0x3e) return "x86_64-unknown-linux-gnu";
    if (machine === 0xb7) return "aarch64-unknown-linux-gnu";
  }
  const isMachO64 = bytes.length > 7 && view.getUint32(0, true) === 0xfeedfacf;
  if (isMachO64 && view.getUint32(4, true) === 0x0100000c) return "aarch64-apple-darwin";
  throw new Error("binary is not an ELF or Mach-O for a release target");
}

export const tarballName = (version: string, target: Target, name: Package = "uniji") => `${name}-${version}-${target}.tar.gz`;

export const artifactsDir = (root: string, version: string) => join(root, "target/release-artifacts", version);
/** One target's packages, a directory each. */
export const stagedDir = (root: string, version: string, target: Target) => join(artifactsDir(root, version), "staged", target);
/** One package's members, laid out as its tarball holds them. */
export const packageDir = (root: string, version: string, target: Target, name: Package) => join(stagedDir(root, version, target), name);

export function sha256(bytes: Uint8Array): string {
  return new Bun.CryptoHasher("sha256").update(bytes).digest("hex");
}

export const checksumFile = (sums: Record<string, string>) =>
  Object.entries(sums)
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([file, sum]) => `${sum}  ${file}\n`)
    .join("");

export function parseChecksums(text: string): Record<string, string> {
  return Object.fromEntries([...text.matchAll(/^([0-9a-f]{64})  (.+)$/gm)].map(([, sum, file]) => [file, sum]));
}

function tar(args: string[]): Uint8Array {
  const proc = Bun.spawnSync(["tar", ...args], { env: { ...Bun.env, COPYFILE_DISABLE: "1" }, stdout: "pipe", stderr: "pipe" });
  if (proc.exitCode !== 0) throw new Error(`tar ${args.join(" ")} failed: ${proc.stderr.toString()}`);
  return proc.stdout;
}

export function packTarball(out: string, staged: string, name: Package): void {
  const members = membersOf(name);
  // A staged tree that crossed machines as a workflow artifact comes back without its modes.
  for (const member of members) chmodSync(join(staged, member), 0o755);
  // bsdtar's pax headers for macOS xattrs make GNU tar warn on every Linux install.
  tar(["--no-xattrs", "-czf", out, "-C", staged, ...members]);
}

export function verifyTarball(path: string, target: Target, name: Package): void {
  if (/(LIBARCHIVE|SCHILY)\.xattr\./.test(gunzipSync(readFileSync(path)).toString("latin1"))) {
    throw new Error(`${path} carries extended-attribute headers`);
  }
  const members = tar(["-tzf", path]).toString().split("\n").filter(Boolean).map((m) => m.replace(/^\.\//, ""));
  const files = members.filter((m) => !m.endsWith("/")).sort();
  const expected = membersOf(name).sort();
  if (files.join() !== expected.join()) throw new Error(`${path} holds [${files}], expected [${expected}]`);
  for (const binary of binariesOf(name)) {
    const triple = binaryTriple(tar(["-xzOf", path, binary]));
    if (triple !== target) throw new Error(`${path} holds a ${triple} ${binary}, expected ${target}`);
  }
}

export type Packed = { dir: string; tarballs: string[] };
export type Release = Packed & { warnings: string[] };

const releasable = (root: string, version: string, dirty: boolean) =>
  assertReleasable(version, workspaceVersion(readFileSync(join(root, "Cargo.toml"), "utf8")), dirty);

/** Build one target and lay out each package's members, unsigned. */
export function stage(root: string, version: string, target: Target, ops: Pick<Ops, "isDirty" | "generate" | "buildBinary">): string {
  releasable(root, version, ops.isDirty());
  const packages = PACKAGE_NAMES.map((name) => {
    const generated = Object.entries(PACKAGES[name].generated).map(([member, args]) => [member, ops.generate(args)] as const);
    for (const [member, text] of generated) {
      if (text.trim() === "") throw new Error(`generating ${member} printed nothing`);
    }
    return { name, generated };
  });
  const built = packages.map((each) => ({ ...each, binaries: binariesOf(each.name).map((binary) => [binary, ops.buildBinary(target, binary)] as const) }));
  rmSync(stagedDir(root, version, target), { recursive: true, force: true });
  for (const { name, generated, binaries } of built) {
    const dir = packageDir(root, version, target, name);
    for (const member of membersOf(name)) mkdirSync(dirname(join(dir, member)), { recursive: true });
    for (const [member, text] of generated) writeFileSync(join(dir, member), text);
    for (const [binary, path] of binaries) copyFileSync(path, join(dir, binary));
    for (const script of PACKAGES[name].scripts) copyFileSync(join(root, script), join(dir, script));
  }
  return stagedDir(root, version, target);
}

/** Sign and notarize the staged macOS binaries in place, keeping each notary log beside them; returns what could not be kept. */
export function sign(root: string, version: string, signing: Signing, ready: Ready = signingReady(signing)): string[] {
  const dir = artifactsDir(root, version);
  const staged = TARGETS.filter((target) => isMacos(target) && existsSync(stagedDir(root, version, target)));
  if (staged.length === 0) throw new Error(`no macOS target is staged under ${dir}`);
  const warnings: string[] = [];
  for (const target of staged) {
    const binaries = PACKAGE_NAMES.flatMap((name) => binariesOf(name).map((binary) => join(packageDir(root, version, target, name), binary)));
    const { id, log, logError } = signAndNotarize(binaries, ready, signing);
    if (log !== undefined) writeFileSync(join(dir, `notary-${target}.json`), log);
    else warnings.push(`notary log of ${target} submission ${id} unavailable: ${logError}`);
  }
  return warnings;
}

/** Pack every target's staged packages, check each tarball, and write their checksums. */
export function pack(root: string, version: string): Packed {
  const dir = artifactsDir(root, version);
  const packed = TARGETS.flatMap((target) => PACKAGE_NAMES.map((name) => ({ target, name })));
  const missing = packed.find(({ target, name }) => !existsSync(packageDir(root, version, target, name)));
  if (missing) throw new Error(`${missing.name} for ${missing.target} is not staged under ${dir}`);
  const sums: Record<string, string> = {};
  const tarballs = packed.map(({ target, name }) => {
    const file = tarballName(version, target, name);
    const out = join(dir, file);
    packTarball(out, packageDir(root, version, target, name), name);
    verifyTarball(out, target, name);
    sums[file] = sha256(readFileSync(out));
    return out;
  });
  writeFileSync(join(dir, "SHA256SUMS"), checksumFile(sums));
  return { dir, tarballs };
}

export function release(root: string, version: string, ops: Ops): Release {
  releasable(root, version, ops.isDirty());
  const ready = signingReady(ops.signing);
  rmSync(artifactsDir(root, version), { recursive: true, force: true });
  for (const target of TARGETS) stage(root, version, target, ops);
  const warnings = sign(root, version, ops.signing, ready);
  return { ...pack(root, version), warnings };
}

function run(cmd: string[], cwd: string, env: Record<string, string> = {}): string {
  const proc = Bun.spawnSync(cmd, { cwd, env: { ...Bun.env, ...env }, stdout: "pipe", stderr: "inherit" });
  if (proc.exitCode !== 0) throw new Error(`${cmd.join(" ")} exited ${proc.exitCode}`);
  return proc.stdout.toString();
}

export type Gh = (args: string[]) => { code: number; stdout: string; stderr: string };

/** Create the tag's GitHub release with the packed tarballs and their checksums, or finish one a failed run left. */
export function publish(dir: string, version: string, notesFile: string, repo: string, gh: Gh): void {
  const tag = `v${version}`;
  const sums = join(dir, "SHA256SUMS");
  const assets = [...Object.keys(parseChecksums(readFileSync(sums, "utf8"))).map((file) => join(dir, file)), sums];
  const must = (args: string[]) => {
    const { code, stderr } = gh(args);
    if (code !== 0) throw new Error(`gh ${args.slice(0, 2).join(" ")} exited ${code}: ${stderr.trim()}`);
  };
  const view = gh(["release", "view", tag, "--repo", repo, "--json", "isDraft", "-q", ".isDraft"]);
  if (view.code !== 0) {
    must(["release", "create", tag, "--repo", repo, "--verify-tag", "--title", `uniji ${version}`, "--notes-file", notesFile, ...assets]);
    return;
  }
  must(["release", "upload", tag, "--repo", repo, "--clobber", ...assets]);
  // An interrupted `gh release create` leaves a draft: it uploads the assets before publishing.
  if (view.stdout.trim() === "true") must(["release", "edit", tag, "--repo", repo, "--draft=false"]);
}

export const ghCli: Gh = (args) => {
  const proc = Bun.spawnSync(["gh", ...args], { stdout: "pipe", stderr: "pipe" });
  return { code: proc.exitCode ?? -1, stdout: proc.stdout.toString(), stderr: proc.stderr.toString() };
};

export type Verb =
  | { kind: "all" }
  | { kind: "stage"; target: Target }
  | { kind: "sign" }
  | { kind: "pack" }
  | { kind: "publish"; notes: string; repo: string };

const USAGE =
  "usage: bun scripts/release-artifacts.ts <version> [stage <target> | sign | pack | publish <notes-file> [--repo <owner/name>]] [--sha <sha>]";

function parseVerb([kind, arg, ...extra]: string[], repo: string): Verb | undefined {
  if (kind === undefined) return { kind: "all" };
  if (kind === "publish" && arg !== undefined && extra.length === 0) return { kind, notes: arg, repo };
  if (kind === "stage" && extra.length === 0 && (TARGETS as readonly string[]).includes(arg ?? "")) return { kind, target: arg as Target };
  if ((kind === "sign" || kind === "pack") && arg === undefined) return { kind };
  return undefined;
}

export function parseArgs(argv: string[]): { version: string; sha: string | undefined; verb: Verb } {
  const [version, ...rest] = argv;
  const flag = (name: string): { given: boolean; value: string | undefined } => {
    const at = rest.indexOf(name);
    return at === -1 ? { given: false, value: undefined } : { given: true, value: rest.splice(at, 2)[1] };
  };
  const sha = flag("--sha");
  const repo = flag("--repo");
  const verb = parseVerb(rest, repo.value ?? RELEASES);
  const stamps = verb?.kind === "all" || verb?.kind === "stage";
  const badSha = sha.given && (!stamps || !sha.value?.match(/^[0-9a-f]{7,40}$/));
  const badRepo = repo.given && (verb?.kind !== "publish" || !repo.value?.match(/^[^/\s]+\/[^/\s]+$/));
  if (!version || !verb || badSha || badRepo) throw new Error(USAGE);
  return { version, sha: sha.value, verb };
}

export function localOps(root: string, stamp?: string): Ops {
  const sha = () => stamp ?? run(["git", "rev-parse", "--short", "HEAD"], root).trim();
  return {
    signing: appleSigning,
    generate: (args) =>
      run(["cargo", "run", "--quiet", "--release", "--locked", "-p", "uniji", "--bin", "uniji", "--", ...args], root, {
        UNIJI_BUILD_SHA: sha(),
      }),
    isDirty: () => run(["git", "status", "--porcelain"], root).trim() !== "",
    buildBinary(target, binary) {
      // zig links against a glibc older than a Linux build host's, so the binary runs on older distributions too.
      const throughZig = !isMacos(target);
      if (throughZig) {
        const installed = run(["rustup", "target", "list", "--installed"], root).split("\n");
        if (!installed.includes(target)) throw new Error(`missing rust target: rustup target add ${target}`);
        const runs = (cmd: string[]) => Bun.spawnSync(cmd, { cwd: root }).exitCode === 0;
        // `cargo zigbuild --version` is rejected as a build flag; only the bare binary answers it.
        if (!runs(["cargo-zigbuild", "--version"]) || !runs(["zig", "version"])) {
          throw new Error("missing cargo-zigbuild or zig: a Linux target links through both");
        }
      }
      run(
        ["cargo", throughZig ? "zigbuild" : "build", "--release", "--locked", "-p", binary, "--bin", binary, "--target", target, "--target-dir", "target"],
        root,
        { UNIJI_BUILD_SHA: sha() },
      );
      const built = join(root, "target", target, "release", binary);
      if (!existsSync(built)) throw new Error(`build left no ${built}`);
      return built;
    },
  };
}

if (import.meta.main) {
  const root = join(dirname(import.meta.path), "..");
  try {
    const { version, sha, verb } = parseArgs(Bun.argv.slice(2));
    const warn = (warnings: string[]) => warnings.forEach((warning) => console.error(`release-artifacts: ${warning}`));
    if (verb.kind === "stage") {
      console.log(`${verb.target} staged in ${stage(root, version, verb.target, localOps(root, sha))}`);
    } else if (verb.kind === "sign") {
      warn(sign(root, version, appleSigning));
      console.log(`macOS binaries of ${version} signed and notarized in ${artifactsDir(root, version)}`);
    } else if (verb.kind === "publish") {
      publish(artifactsDir(root, version), version, verb.notes, verb.repo, ghCli);
      console.log(`v${version} published on ${verb.repo}`);
    } else if (verb.kind === "pack") {
      console.log(`release artifacts for ${version} written to ${pack(root, version).dir}`);
    } else {
      const { dir, warnings } = release(root, version, localOps(root, sha));
      warn(warnings);
      console.log(`release artifacts for ${version} written to ${dir}`);
    }
  } catch (error) {
    console.error(`release-artifacts: ${error instanceof Error ? error.message : error}`);
    process.exit(1);
  }
}
