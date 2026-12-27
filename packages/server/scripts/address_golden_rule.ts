// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The golden CI rule (docs/addressing-design.md §3, item 3). A pull request
 * that changes a golden recording what a build writes (a corpus `.build.sql`,
 * the incremental DML in `dialect_statements.golden.json`, an extract
 * conformance golden) must say whether stored addresses follow: either it
 * bumps a scheme or an epoch (a version constant of the address module, or
 * an entry of `DIALECT_EPOCHS`), or one of its changesets carries an
 * `address: shape-only` line naming the dialects whose SQL changed shape
 * only, or an `address: moved` line saying why every stored address moves
 * (the 0.28.0 flip to the text address, whose scheme constant predates it).
 * The `upgrade-malloy` pull request falls under it like any other.
 *
 * Self-attested: CI checks that the choice was made, not that it is right.
 * The cross-release captures catch a wrong `shape-only`.
 */

/** The goldens the rule holds, as repository paths. */
export const ADDRESS_GOLDENS: readonly RegExp[] = [
   /^packages\/server\/tests\/goldens\/materialization\/corpus\/.*\.build\.sql$/,
   /^packages\/server\/src\/service\/materialization\/run\/dialect_statements\.golden\.json$/,
   /^packages\/server\/tests\/goldens\/materialization\/extract_conformance\//,
];

/**
 * Where a bump is made: the line that holds each scheme's value, by file. A
 * bump is a change to the quoted value on that line; a line that only
 * mentions the constant (a read of it), or an edit that leaves the value as
 * it was, is no bump.
 */
export const BUMP_SITES: Readonly<Record<string, RegExp>> = {
   // The scheme's value. An epoch is the epoch map's literal, compared
   // whole ({@link epochLiteralOf}), never a line that looks like an entry.
   "packages/server/src/service/address/stored_address.ts":
      /^\s*export const STORED_ADDRESS_SCHEME = "[^"]*";\s*$/,
   "packages/server/src/service/address/extract_name.ts":
      /^\s*const NAME_SCHEME = "[^"]*";\s*$/,
   "packages/server/src/service/address/address_spelling.ts":
      /^\s*export const ADDRESS_SPELLING_VERSION = "[^"]*";\s*$/,
   "packages/server/src/service/address/stored_identity.ts":
      /^\s*export const STORED_IDENTITY_VERSION = "[^"]*";\s*$/,
   "packages/server/src/service/address/connection_defaults.ts":
      /^\s*export const CONNECTION_DEFAULTS_VERSION = "[^"]*";\s*$/,
};

const SHAPE_ONLY = /^[ \t]*address:[ \t]*shape-only[ \t]+\S/m;
/** Every stored address moves, for the reason the line gives. */
const MOVED = /^[ \t]*address:[ \t]*moved[ \t]+\S/m;

export interface GoldenRuleInput {
   /** Every file the pull request changes. */
   changed: readonly string[];
   /** Each changed bump site's text on the base and on the pull request, by path. */
   bumpSites: Readonly<Record<string, { base: string; head: string }>>;
   /** The text of each changeset the pull request adds or changes. */
   changesets: readonly string[];
   /**
    * stored_address.ts on the base and on the pull request, when it
    * changes: an epoch bump is a change to its epoch map's literal.
    */
   storedAddress?: { base: string; head: string };
}

/** The file that holds the epoch map. */
export const EPOCH_FILE =
   "packages/server/src/service/address/stored_address.ts";

/**
 * The entries of `DIALECT_EPOCHS`'s literal in `text`, comments dropped and
 * whitespace and commas folded; undefined when the literal is not found.
 */
export function epochLiteralOf(text: string): string | undefined {
   const found =
      /export const DIALECT_EPOCHS\b[^=]*=\s*Object\.freeze\(\s*\{([^}]*)\}/.exec(
         text,
      );
   return found?.[1]
      .replace(/\/\*[\s\S]*?\*\/|\/\/[^\n]*/g, "")
      .replace(/\s+/g, "")
      .replace(/,$/, "");
}

/** The quoted value on the line of `text` that `site` matches; undefined when none does. */
export function bumpValueOf(text: string, site: RegExp): string | undefined {
   const line = text.split("\n").find((l) => site.test(l));
   return line === undefined ? undefined : /"([^"]*)"/.exec(line)?.[1];
}

/** Undefined when the rule holds; else what to do, naming the goldens. */
export function addressGoldenVerdict(
   input: GoldenRuleInput,
): string | undefined {
   const goldens = input.changed.filter((f) =>
      ADDRESS_GOLDENS.some((re) => re.test(f)),
   );
   if (goldens.length === 0) return undefined;
   const epochs =
      input.storedAddress !== undefined &&
      epochLiteralOf(input.storedAddress.base) !==
         epochLiteralOf(input.storedAddress.head);
   const bumped =
      epochs ||
      Object.entries(BUMP_SITES).some(([file, re]) => {
         const texts = input.bumpSites[file];
         if (texts === undefined) return false;
         const head = bumpValueOf(texts.head, re);
         return head !== undefined && head !== bumpValueOf(texts.base, re);
      });
   if (bumped) return undefined;
   if (
      input.changesets.some((text) => SHAPE_ONLY.test(text) || MOVED.test(text))
   ) {
      return undefined;
   }
   return (
      `This pull request changes ${goldens.length} golden(s) that record what a build writes ` +
      `(${goldens.slice(0, 3).join(", ")}${goldens.length > 3 ? ", …" : ""}). ` +
      "Say whether stored addresses follow: bump a scheme or a dialect's epoch " +
      "(docs/addressing-design.md §2), or add a changeset line " +
      "`address: shape-only <dialects>` naming the dialects whose SQL changed shape only, " +
      "or `address: moved <why>` when every stored address moves."
   );
}
