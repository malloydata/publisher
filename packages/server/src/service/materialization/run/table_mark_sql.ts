// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The mark Publisher reads in a warehouse or a storage destination, and how
 * it is read back: the ownership mark on a table an auto-run built at an
 * author's `name=` (table_ownership.ts).
 *
 * Pure. The SQL that probes and writes the marks differs by dialect and is in
 * warehouse_sql.ts.
 */

/** The `owner` a mark carries for a package: `<environment>/<package>`. */
export function packageOwner(
   environmentName: string,
   packageName: string,
): string {
   return `${environmentName}/${packageName}`;
}

/**
 * The prefix of the ownership mark on a table a build wrote
 * (table_ownership.ts).
 */
export const OWNED_TABLE_MARK = "malloy-publisher:table";

/**
 * Which build wrote a table, as its mark's `build=` field stamps it: the
 * first {@link STAMP_ADDRESS_LEN} characters of the address it was built at,
 * its generation, and whether it was a full rebuild of an incremental table
 * (a reseed). Written on the staging table before its swap, so the rename
 * carries it, and again with the mark after every build, a delta included.
 */
export interface BuildStamp {
   address: string;
   generation: number;
   reseed: boolean;
   /**
    * The run that wrote it, on a staging table only (`@<run>`): two runners
    * build one generation under one staging name, and only this tells an
    * interrupted run's own staging table from another runner's build in
    * progress. The mark the swap's table is given after the build names none.
    */
   run?: string;
   /**
    * A host instructed the build (`:h`): only such a build proves a host's
    * re-sent instruction (already_built.ts). A standalone run mints its
    * generations from its own store, so its numbers can meet a host's.
    */
   host?: boolean;
   /**
    * When the stamp was written, in whole seconds since the epoch (`:t`,
    * base 36): at or before the build's `builtAt`, so an entry read back
    * from the table never reads fresher than its build.
    */
   at?: number;
}

/** How much of an address a build stamp keeps. */
const STAMP_ADDRESS_LEN = 12;

/** `address` as a build stamp names it. */
export function stampAddress(address: string): string {
   return address.replace(/-/g, "").substring(0, STAMP_ADDRESS_LEN);
}

/**
 * The `build=` field of a mark:
 * `build=<address, 12 chars>:<generation>[:r][:h][:t<seconds, base 36>][@<run>]`.
 */
export function buildStampField(stamp: BuildStamp): string {
   const at =
      stamp.at !== undefined && Number.isSafeInteger(stamp.at) && stamp.at >= 0
         ? `:t${stamp.at.toString(36)}`
         : "";
   return `build=${stampAddress(stamp.address)}:${stamp.generation}${stamp.reseed ? ":r" : ""}${stamp.host ? ":h" : ""}${at}${stamp.run !== undefined ? `@${encodeURIComponent(stamp.run)}` : ""}`;
}

/** Now, as a stamp's `at`: whole seconds since the epoch. */
export function stampSecondsNow(): number {
   return Math.floor(Date.now() / 1000);
}

/** Whether `stamp` names generation `generation` of the build at `address`. */
export function stampNames(
   stamp: BuildStamp | undefined,
   address: string,
   generation: number,
): boolean {
   return (
      stamp !== undefined &&
      stamp.address === stampAddress(address) &&
      stamp.generation === generation
   );
}

/** A `build=` field's value read back, or undefined when it is not one. */
function parseBuildStamp(value: string): BuildStamp | undefined {
   const m =
      /^([0-9a-z]{1,12}):([1-9][0-9]{0,15})(:r)?(:h)?(?::t([0-9a-z]{1,8}))?(?:@([^\s@]{1,128}))?$/.exec(
         value,
      );
   if (!m) return undefined;
   const generation = Number(m[2]);
   if (!Number.isSafeInteger(generation)) return undefined;
   let run: string | undefined;
   if (m[6] !== undefined) {
      try {
         run = decodeURIComponent(m[6]);
      } catch {
         return undefined;
      }
   }
   return {
      address: m[1],
      generation,
      reseed: m[3] !== undefined,
      ...(m[4] !== undefined ? { host: true } : {}),
      ...(m[5] !== undefined ? { at: parseInt(m[5], 36) } : {}),
      ...(run !== undefined ? { run } : {}),
   };
}

/**
 * What a table's ownership mark says: the package that built it (`owner`,
 * `<environment>/<package>`), from 0.16.0 where the table is (`table`, the
 * fully qualified location the warehouse's catalog reports for it), and from
 * 0.28.0 which build wrote it (`build`). A mark an earlier release wrote has
 * neither of the last two.
 */
interface OwnedTableMark {
   owner: string;
   table?: string;
   build?: BuildStamp;
}

/**
 * The mark read back from a table's comment, or undefined when the comment
 * is not one: exactly the prefix, then `owner=`, then optionally `table=`,
 * then optionally `build=`, each once and nothing else. Accepts BigQuery's
 * double-quoted TABLE_OPTIONS spelling.
 */
export function parseOwnedTableMark(
   comment: unknown,
): OwnedTableMark | undefined {
   if (typeof comment !== "string") return undefined;
   let text = comment.trim();
   if (text.length >= 2 && text.startsWith('"') && text.endsWith('"')) {
      text = text.slice(1, -1);
   }
   const all = text.split(" ");
   if (all.length < 2 || all.length > 4) return undefined;
   if (all[0] !== OWNED_TABLE_MARK) return undefined;
   let build: BuildStamp | undefined;
   const last = all[all.length - 1];
   if (all.length > 2 && last.startsWith("build=")) {
      build = parseBuildStamp(last.slice("build=".length));
      if (build === undefined) return undefined;
   }
   const fields = build === undefined ? all : all.slice(0, -1);
   if (fields.length > 3) return undefined;
   const decode = (field: string, key: string): string | undefined => {
      if (!field.startsWith(`${key}=`)) return undefined;
      const encoded = field.slice(key.length + 1);
      if (encoded === "") return undefined;
      try {
         return decodeURIComponent(encoded);
      } catch {
         return undefined;
      }
   };
   const owner = decode(fields[1], "owner");
   if (owner === undefined) return undefined;
   const stamped = build === undefined ? {} : { build };
   if (fields.length === 2) return { owner, ...stamped };
   const table = decode(fields[2], "table");
   return table === undefined ? undefined : { owner, table, ...stamped };
}

/**
 * Whether a comment starts as an ownership mark does, whether or not
 * {@link parseOwnedTableMark} reads the rest: a later release may write a
 * field this one does not know. A drop refuses such a table.
 */
export function startsAsOwnedTableMark(comment: unknown): boolean {
   return (
      typeof comment === "string" &&
      comment.trim().replace(/^"/, "").startsWith(OWNED_TABLE_MARK)
   );
}

/** The build stamp a table's comment carries, or undefined when it carries none. */
export function parseBuildStampComment(
   comment: unknown,
): BuildStamp | undefined {
   return parseOwnedTableMark(comment)?.build;
}

/**
 * The owner a table's ownership mark names (`<environment>/<package>`), with
 * or without the table it names, or undefined when the comment is not one.
 */
export function parseOwnedTableComment(comment: unknown): string | undefined {
   return parseOwnedTableMark(comment)?.owner;
}
