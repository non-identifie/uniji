// The code-signing identities a keychain holds, the one to sign `uniji` with, and what `codesign` reports of a signature.

export const IDENTIFIER = "sh.uniji.cli";
export const DEFAULT_MATCH = "Developer ID Application";
export const IDENTITY_ENV = "UNIJI_SIGNING_IDENTITY";

export type Identity = { hash: string; name: string };
export type Signature = { identifier: string | null; team: string | null; adhoc: boolean };

export function parseIdentities(output: string): Identity[] {
  return [...output.matchAll(/^\s*\d+\)\s+([0-9A-F]{40})\s+"(.*)"\s*$/gm)].map(([, hash, name]) => ({ hash, name }));
}

export function parseSignature(output: string): Signature {
  const field = (key: string) => new RegExp(`^${key}=(.*)$`, "m").exec(output)?.[1].trim() ?? null;
  const team = field("TeamIdentifier");
  return {
    identifier: field("Identifier"),
    team: team === "not set" ? null : team,
    adhoc: field("Signature") === "adhoc" || /not signed at all/.test(output),
  };
}

/** The one identity to sign with, `null` when none matches, or a throw when the choice is ambiguous or was asked for and is absent. */
export function chooseIdentity(identities: Identity[], override: string | undefined): Identity | null {
  const match = override?.trim() || DEFAULT_MATCH;
  const hits = identities.filter((identity) => identity.hash === match || identity.name.includes(match));
  if (hits.length === 1) return hits[0];
  if (hits.length > 1) {
    // why: two Developer ID certificates are an expiring one and its replacement; picking by keychain order
    // would make the requirement depend on that order.
    throw new Error(`${hits.length} signing identities match "${match}": ${hits.map((h) => h.name).join(", ")}. Set ${IDENTITY_ENV} to select one.`);
  }
  if (override?.trim()) throw new Error(`no signing identity matches ${IDENTITY_ENV}="${match}"`);
  return null;
}
