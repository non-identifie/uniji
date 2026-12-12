// Sign the macOS release binaries and have Apple notarize them, for scripts/release-artifacts.ts.
// The identity is a "Developer ID Application" certificate in the keychain; the notary credential is an
// App Store Connect API key, read from `UNIJI_ASC_LOCAL_DIR` or `~/.config/uniji/testflight`.

import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync } from "node:fs";
import { homedir, tmpdir } from "node:os";
import { basename, join } from "node:path";

import { chooseIdentity, DEFAULT_MATCH, IDENTIFIER, type Identity, IDENTITY_ENV, parseIdentities, parseSignature, type Signature } from "./signing-identity.ts";

export const ENTITLEMENTS = join(import.meta.dir, "release-entitlements.plist");

export type Notary = { key: string; keyId: string; issuer: string };
export type Ready = { identity: Identity; notary: Notary };
export type ReleaseSignature = Signature & { developerId: boolean; runtime: boolean; timestamp: boolean };
export type Submission = { code: number; stdout: string; stderr: string };
export type Notarized = { id: string; log?: string; logError?: string };

export type Signing = {
  identityOverride: string | undefined;
  identities(): Identity[];
  notary(): Notary;
  sign(path: string, identity: Identity): void;
  read(path: string): ReleaseSignature;
  submit(paths: string[], notary: Notary): Submission;
  log(id: string, notary: Notary): string;
};

export function parseReleaseSignature(output: string): ReleaseSignature {
  return {
    ...parseSignature(output),
    developerId: new RegExp(`^Authority=${DEFAULT_MATCH}: `, "m").test(output),
    runtime: /^CodeDirectory .*flags=0x[0-9a-f]+\([^)]*\bruntime\b/m.test(output),
    timestamp: /^Timestamp=./m.test(output),
  };
}

export function readNotary(dir: string): Notary {
  const key = join(dir, "AuthKey.p8");
  const envFile = join(dir, "asc.env");
  if (!existsSync(key) || !existsSync(envFile)) throw new Error(`no notary credential in ${dir}: it needs AuthKey.p8, an App Store Connect API key, and an asc.env setting UNIJI_ASC_KEY_ID and UNIJI_ASC_ISSUER_ID`);
  const mode = (statSync(key).mode & 0o777).toString(8);
  if (mode !== "600") throw new Error(`refusing ${key}: expected mode 600, found ${mode}; run: chmod 600 ${key}`);
  if (!readFileSync(key, "utf8").startsWith("-----BEGIN PRIVATE KEY-----")) throw new Error(`${key} is not a PEM private key`);
  const env = readFileSync(envFile, "utf8");
  const value = (name: string) => new RegExp(`^UNIJI_${name}=(["']?)([^\\s"']+)\\1$`, "m").exec(env)?.[2];
  const keyId = value("ASC_KEY_ID");
  const issuer = value("ASC_ISSUER_ID");
  if (!keyId || !issuer) throw new Error(`${envFile} must set UNIJI_ASC_KEY_ID and UNIJI_ASC_ISSUER_ID`);
  return { key, keyId, issuer };
}

export function signingReady(ops: Pick<Signing, "identities" | "identityOverride" | "notary">): Ready {
  const identity = chooseIdentity(ops.identities(), ops.identityOverride);
  if (!identity) throw new Error(`no "${DEFAULT_MATCH}" identity in the keychain: create one, or import a .p12 holding the certificate and its private key`);
  if (!identity.name.startsWith(`${DEFAULT_MATCH}: `)) {
    throw new Error(`${IDENTITY_ENV} selects "${identity.name}": the notary accepts only a "${DEFAULT_MATCH}" identity`);
  }
  return { identity, notary: ops.notary() };
}

function assertSigned(path: string, signature: ReleaseSignature): void {
  const missing = [
    signature.identifier !== IDENTIFIER && "identifier",
    !signature.team && "team",
    !signature.developerId && "Developer ID",
    !signature.runtime && "hardened runtime",
    !signature.timestamp && "secure timestamp",
  ].filter(Boolean);
  if (missing.length > 0) throw new Error(`${path} is signed without its ${missing.join(", ")}: ${JSON.stringify(signature)}`);
}

function parseAnswer({ code, stdout, stderr }: Submission): { id: string; status: string } {
  try {
    const { id, status } = JSON.parse(stdout);
    if (typeof id === "string" && id && typeof status === "string" && status) return { id, status };
  } catch {}
  throw new Error(`the notary gave no readable answer (exit ${code}): ${(stderr.trim() || stdout.trim() || "no output")}`);
}

/** Sign every binary in place, then have one submission accept them all; anything short of `Accepted` throws. */
export function signAndNotarize(paths: string[], { identity, notary }: Ready, ops: Signing): Notarized {
  for (const path of paths) {
    ops.sign(path, identity);
    assertSigned(path, ops.read(path));
  }
  const submission = ops.submit(paths, notary);
  const { id, status } = parseAnswer(submission);
  const read = (): Omit<Notarized, "id"> => {
    try {
      return { log: ops.log(id, notary) };
    } catch (error) {
      return { logError: (error as Error).message };
    }
  };
  const { log, logError } = read();
  // notarytool's exit code on a refusal is undocumented, so the answer decides and a failing exit can only veto it.
  if (status !== "Accepted" || submission.code !== 0) {
    throw new Error(`the notary did not accept submission ${id} (status ${status}, exit ${submission.code}):\n${log ?? `log unavailable: ${logError}`}`);
  }
  return logError === undefined ? { id, log } : { id, logError };
}

export const codesignArgs = (path: string, identity: Identity) => [
  "codesign", "--force", "--sign", identity.hash, "--identifier", IDENTIFIER,
  "--options", "runtime", "--timestamp", "--entitlements", ENTITLEMENTS, path,
];

const credentialArgs = ({ key, keyId, issuer }: Notary) => ["--key", key, "--key-id", keyId, "--issuer", issuer];

export const notaryArgs = (zip: string, notary: Notary) => [
  "xcrun", "notarytool", "submit", zip, ...credentialArgs(notary),
  "--wait", "--timeout", "1h", "--output-format", "json",
];

const NOTARY_HANG_MS = 90 * 60 * 1000;

function run(argv: string[], timeout?: number): Submission {
  const proc = Bun.spawnSync(argv, { stdout: "pipe", stderr: "pipe", timeout, killSignal: "SIGKILL" });
  return { code: proc.exitCode ?? -1, stdout: proc.stdout.toString(), stderr: proc.stderr.toString() };
}

function must(argv: string[]): Submission {
  const result = run(argv);
  if (result.code !== 0) throw new Error(`${argv.slice(0, 2).join(" ")} failed (exit ${result.code}): ${`${result.stdout}${result.stderr}`.trim()}`);
  return result;
}

export const credentialDir = () => Bun.env.UNIJI_ASC_LOCAL_DIR || join(homedir(), ".config/uniji/testflight");

export const appleSigning: Signing = {
  identityOverride: Bun.env[IDENTITY_ENV],
  identities: () => parseIdentities(must(["security", "find-identity", "-v", "-p", "codesigning"]).stdout),
  notary: () => readNotary(credentialDir()),
  sign(path, identity) {
    must(codesignArgs(path, identity));
    must(["codesign", "--verify", "--strict", path]);
  },
  read: (path) => parseReleaseSignature(must(["codesign", "-dvv", path]).stderr),
  submit(paths, notary) {
    const stage = mkdtempSync(join(tmpdir(), "uniji-notary-"));
    try {
      const payload = join(stage, "uniji");
      const zip = join(stage, "uniji.zip");
      mkdirSync(payload);
      for (const path of paths) copyFileSync(path, join(payload, basename(path)));
      must(["ditto", "-c", "-k", payload, zip]);
      return run(notaryArgs(zip, notary), NOTARY_HANG_MS);
    } finally {
      rmSync(stage, { recursive: true, force: true });
    }
  },
  log: (id, notary) => must(["xcrun", "notarytool", "log", id, ...credentialArgs(notary)]).stdout,
};
