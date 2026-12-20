// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The readable name Publisher gives a table it names itself:
 *
 *    [<container>.]<pkg>__<file>__<source>[__v<ver>]__p<8 hex>
 *
 * The prefix, `<pkg>__<file>__<source>[__v<ver>]`, is the control plane's
 * too: the same segments, sanitizing, budgets and truncation order, so a
 * hosted table and a standalone one read alike in a warehouse listing. Only
 * the tail differs. A hosted name ends `__g<seq>__<12 hex>`; a standalone one
 * ends `__p<8 hex>`, the first 8 hex of a hash over the table's identity
 * (environment, package, model path, source, version), so two packages, or
 * two environments, on one schema never write one table, and a name
 * Publisher chose still ends the one way an author's `name=` may not
 * (table_ownership.ts).
 *
 * Uniqueness never rests on the readable parts, which are sanitized and may
 * be cut: it rests on the hash.
 *
 * Pure.
 */

import { capabilitiesOf } from "./dialect";
import { digest, short } from "../../address/digest";

/** The floors of the truncation steps (see {@link fitReadable}). */
const PKG_FILE_FLOOR = 6;
const SOURCE_FLOOR = 8;
const LAST_FLOOR = 4;

/** The longest a non-semantic version's segment may be. */
const VERSION_CAP = 10;

/**
 * The generated companions' suffixes, each after its author's file name
 * (`a.malloy.preaggregate.malloy`). The control plane keeps the same list, and
 * both sides pin it in a test, so a suffix added on one side fails until the
 * other has it too.
 */
export const COMPANION_SUFFIXES: readonly string[] = [
   ".materialize.malloy",
   ".materialize-build.malloy",
   ".materialize-level.malloy",
   ".persist-view.malloy",
   ".preaggregate.malloy",
   ".view-author.malloy",
   ".rollup-author.malloy",
];

/** The suffixes a generated file adds after its author's model file name. */
const GENERATED_SUFFIXES = [...COMPANION_SUFFIXES, ".materialize-chain.malloy"];

/**
 * `label` (a package-relative file) as the author's model it was generated
 * from: `sub/m.malloy.materialize.malloy`, `sub/m.malloy.2.materialize-level.malloy`
 * and the chain copy `sub/m.malloy.d.malloy.0.materialize-chain.malloy` read
 * `sub/m.malloy`. Any other file is unchanged.
 */
export function authorModelOfGenerated(
   label: string | undefined,
): string | undefined {
   if (label === undefined) return undefined;
   for (const suffix of GENERATED_SUFFIXES) {
      if (!label.endsWith(suffix)) continue;
      const stem = label.slice(0, -suffix.length);
      // A numbered copy (a level or build file, a chain copy) names its
      // author first and may name another model after it
      // (`m.malloy.down.malloy.1`): the first `.malloy` name. A direct
      // companion's stem is the author's file name whole, dots and all
      // (`sales.malloy.daily.malloy`).
      if (!/\.\d+$/.test(stem)) {
         if (stem.endsWith(".malloy")) return stem;
         continue;
      }
      const author = /^(.*?\.malloy)(?:\..*)?$/.exec(stem)?.[1];
      if (author !== undefined) return author;
   }
   return label;
}

/** The suffix a persisted view's generated build source carries. */
const VIEW_BUILD_SUFFIX = "__view";

/** The suffix a persisted named query's generated build source carries. */
const QUERY_BUILD_SUFFIX = "__query";

/**
 * The author's names a persisted result's generated build source is named by:
 * `<source>__<view>__view` builds a view, `<query>__query` a named query.
 * Undefined for any other name. The one reader of those names; a name may
 * hold any character a backquoted identifier can, line terminators included.
 */
export function resultOfBuildName(
   name: string,
):
   | { leg: "view"; sourceName: string; viewName: string }
   | { leg: "query"; queryName: string }
   | undefined {
   const view = /^(.+)__(.+)__view$/s.exec(name);
   if (view) return { leg: "view", sourceName: view[1], viewName: view[2] };
   const query = /^(.+)__query$/s.exec(name);
   return query ? { leg: "query", queryName: query[1] } : undefined;
}

/** A persisted named query's name, read off its build source's `name`. */
export function queryNameOfBuildName(name: string): string {
   return name.endsWith(QUERY_BUILD_SUFFIX)
      ? name.slice(0, -QUERY_BUILD_SUFFIX.length)
      : name;
}

/**
 * The leaf budget of a table built with `dialect` (its `leafBudget`
 * capability, matched whatever its case).
 */
export function leafBudget(dialect: string | undefined): number {
   return capabilitiesOf((dialect ?? "").toLowerCase()).leafBudget;
}

/** `s` without leading and trailing underscores. */
function trimUnderscores(s: string): string {
   return s.replace(/^_+|_+$/g, "");
}

/**
 * One readable segment: lowercase; every character outside `[a-z0-9]`
 * becomes `_`; runs of `_` collapse to one; leading and trailing `_` are
 * trimmed; empty becomes `x`; a leading digit takes a `t`. No segment holds
 * `__`, so `__` is a true separator.
 */
export function readableSegment(raw: string | undefined): string {
   const s = trimUnderscores(
      (raw ?? "")
         .toLowerCase()
         .replace(/[^a-z0-9]/g, "_")
         .replace(/_+/g, "_"),
   );
   if (s === "") return "x";
   return /^[0-9]/.test(s) ? `t${s}` : s;
}

/**
 * The `name=` leaf a rollup's retired `namespace=` is rewritten with:
 * `by_<grain>`, lowercased, its words joined by single underscores, so it is
 * a valid leaf ({@link isReadablePrefix}). No leaf reproduces the readable
 * name `namespace=` gave the table, which joins its parts with `__`.
 */
export function rollupLeafOfGrain(grain: readonly string[]): string {
   return readableSegment(["by", ...grain].join("_"));
}

/**
 * What happens to a table renamed to a new name, said once for every message
 * that renames one (the retired `namespace=`, a retired preaggregate spelling's
 * rewrite). It is the rename rule (`run/reclaimer.ts`, `renameVerdict`),
 * which also requires that Publisher named the old table, that this
 * package's records show it built it, and that the replacement is live:
 * those are left to the rule's own section, never claimed exhaustive here.
 */
export const RENAMED_TABLE_RECLAIM =
   "the table is renamed and rebuilt once under the new name, and the auto-run that rebuilds it, " +
   "or a later one, reclaims the old one under the rename rule (docs/materialization.md#the-rename-rule): a host-instructed run never does, " +
   "and none does while a run still in progress or a run of another serving line names the old table, " +
   "while a source the package serves may be at its name, or while another of the rule's guards holds";

/**
 * The `name=` to write for a retired `namespace=` on a rollup at `grain`,
 * and what switching does: no `name=` leaf spells the readable name
 * `namespace=` gave the table, so it is renamed.
 */
export function namespaceRewrite(
   namespace: string,
   grain: readonly string[],
): string {
   const container = namespace.trim();
   if (!isPlainNamePath(container)) {
      return 'write name="<schema>.<table>" in its place, its schema or dataset the one to create the table in';
   }
   return (
      `write name="${container}.${rollupLeafOfGrain(grain)}" in its place. ` +
      `A name= leaf cannot spell the readable name namespace= gave the table, so ${RENAMED_TABLE_RECLAIM}`
   );
}

/**
 * `modelPath` with one generated companion suffix ({@link COMPANION_SUFFIXES})
 * removed, so a companion reads as its author's file: `a.malloy.preaggregate.malloy`
 * is `a.malloy`, and `a_preaggregate.malloy` is itself.
 */
export function authorModelPath(modelPath: string): string {
   for (const suffix of COMPANION_SUFFIXES) {
      if (modelPath.endsWith(suffix)) {
         return modelPath.slice(0, modelPath.length - suffix.length);
      }
   }
   return modelPath;
}

/**
 * The `file` segment of a model path: its author's file's base name, with no
 * directory and no extension (`models/orders.malloy.preaggregate.malloy` is
 * `orders`).
 */
export function fileSegment(modelPath: string | undefined): string {
   let base = authorModelPath(modelPath ?? "");
   base = base.slice(
      Math.max(base.lastIndexOf("/"), base.lastIndexOf("\\")) + 1,
   );
   for (const ext of [".malloynb", ".malloy"]) {
      if (base.endsWith(ext)) {
         base = base.slice(0, base.length - ext.length);
         break;
      }
   }
   return readableSegment(base);
}

/**
 * The `v<ver>` segment of a `scope: version` table: `v<maj>_<min>_<pat>` for
 * a semantic version (a prerelease or build suffix is not shown; the hash
 * tells them apart), else the sanitized version cut to 10.
 */
export function readableVersion(versionId: string | undefined): string {
   const semver = /^v?(\d+)\.(\d+)\.(\d+)/.exec(versionId ?? "");
   if (semver) return `v${semver[1]}_${semver[2]}_${semver[3]}`;
   let s = readableSegment(versionId);
   if (s.startsWith("t") && /^[0-9]/.test(versionId ?? "")) s = s.slice(1);
   if (s.length > VERSION_CAP) s = s.slice(0, VERSION_CAP).replace(/_+$/, "");
   return `v${s}`;
}

/** One character off the end of `part`, and any `_` that leaves trailing. */
function cut(part: string): string {
   const c = part.slice(0, -1).replace(/_+$/, "");
   return c === "" ? part.slice(0, 1) : c;
}

function joinedLength(parts: (string | null)[]): number {
   const present = parts.filter((p): p is string => p !== null);
   return (
      present.reduce((n, p) => n + p.length, 0) +
      Math.max(0, present.length - 1) * 2
   );
}

/** Cut the longer of `pkg` and `file` until the parts fit or both reach `floor`. */
function cutPkgFile(
   parts: [string | null, string | null, string],
   room: number,
   floor: number,
): void {
   while (joinedLength(parts) > room) {
      const pkg = parts[0] ?? "";
      const file = parts[1] ?? "";
      const pkgCuttable = pkg.length > floor;
      const fileCuttable = file.length > floor;
      if (!pkgCuttable && !fileCuttable) return;
      if (pkgCuttable && (!fileCuttable || pkg.length >= file.length)) {
         parts[0] = cut(pkg);
      } else {
         parts[1] = cut(file);
      }
   }
}

/**
 * `pkg__file__source` cut to at most `room` characters, stopping as soon as
 * it fits: (1) the longer of `pkg` and `file`, one character at a time, never
 * below 6 (a tie cuts `pkg`); (2) `source`, never below 8; (3) `pkg` and
 * `file` to 4, longest first; (4) drop `file`, then `pkg`. A trailing `_` a
 * cut leaves is trimmed. Deterministic.
 */
export function fitReadable(
   pkg: string,
   file: string,
   source: string,
   room: number,
): string {
   const parts: [string | null, string | null, string] = [pkg, file, source];
   cutPkgFile(parts, room, PKG_FILE_FLOOR);
   while (joinedLength(parts) > room && parts[2].length > SOURCE_FLOOR) {
      parts[2] = cut(parts[2]);
   }
   cutPkgFile(parts, room, LAST_FLOOR);
   if (joinedLength(parts) > room) parts[1] = null;
   if (joinedLength(parts) > room) parts[0] = null;
   return parts.filter((p): p is string => p !== null).join("__");
}

/**
 * The source a table's name reads: a rollup is `<base>_by_<grain dims>` (the
 * hash tells grains apart, so no digest), a persisted view's build source
 * (`<source>__<view>__view`) is `<source>__<view>`, which reads as
 * `<source>_<view>` once sanitized, a persisted named query's
 * (`<query>__query`, `persistedQuery`) is `<query>`, and anything else its
 * own name. The hash is over the build source's full name, so a query and a
 * source or view whose names read alike still name two tables.
 */
export function sourceLabel(
   name: string,
   rollup?: { baseSourceName: string; grainDimensions: readonly string[] },
   options: { persistedQuery?: boolean } = {},
): string {
   if (rollup) {
      return `${rollup.baseSourceName}_by_${rollup.grainDimensions.join("_")}`;
   }
   if (options.persistedQuery && name.endsWith(QUERY_BUILD_SUFFIX)) {
      return name.slice(0, name.length - QUERY_BUILD_SUFFIX.length);
   }
   return name.endsWith(VIEW_BUILD_SUFFIX)
      ? name.slice(0, name.length - VIEW_BUILD_SUFFIX.length)
      : name;
}

/** What one table Publisher names is for; its name's hash is over all of it. */
export interface TableIdentity {
   environmentName: string;
   packageName: string;
   /** The declaring model's package-relative path, with its extension. */
   modelPath: string;
   /** The planned source's own name (a rollup's or view's build source's). */
   sourceName: string;
   /** The owning version, for a `scope: version` table only. */
   version?: string;
}

/** Whether the table `a` names comes before `b` among the sources sharing one. */
export function namesBefore(
   a: { modelPath: string; label: string },
   b: { modelPath: string; label: string },
): boolean {
   if (a.modelPath !== b.modelPath) return a.modelPath < b.modelPath;
   return a.label < b.label;
}

/**
 * A `name=`'s leaf as a name's prefix: sanitized as a segment
 * ({@link readableSegment}) and cut from its end to `room`, a trailing `_`
 * trimmed. Deterministic.
 */
export function fitPrefix(prefix: string, room: number): string {
   const s = readableSegment(prefix);
   if (s.length <= room) return s;
   const c = s.slice(0, Math.max(1, room)).replace(/_+$/, "");
   return c === "" ? s.slice(0, 1) : c;
}

/**
 * The readable name of the table `identity` names, after the source `label`
 * reads ({@link sourceLabel}): `container`, if any, then
 * `<pkg>__<file>__<source>` fitted to the dialect's budget, `__v<ver>` for a
 * `scope: version` table, and `__p` with 8 hex of the identity's hash.
 *
 * A `prefix` (the leaf of a `name=` that does not name the table outright,
 * under `scope: version`) takes the place of `<pkg>__<file>__<source>`,
 * sanitized and fitted the same way; the tail is never cut.
 */
export function readableTableName(args: {
   identity: TableIdentity;
   label: string;
   container?: string;
   prefix?: string;
   dialect: string | undefined;
}): string {
   const { identity } = args;
   // A frozen preimage: it names a table.
   const hash = short(
      digest([
         "publisher-table/1",
         identity.environmentName,
         identity.packageName,
         identity.modelPath,
         identity.sourceName,
         identity.version ?? null,
      ]),
      8,
   );
   const tail =
      (identity.version !== undefined
         ? `__${readableVersion(identity.version)}`
         : "") + `__p${hash}`;
   const room = Math.max(1, leafBudget(args.dialect) - tail.length);
   const readable =
      args.prefix !== undefined
         ? fitPrefix(args.prefix, room)
         : fitReadable(
              readableSegment(identity.packageName),
              fileSegment(identity.modelPath),
              readableSegment(args.label),
              room,
           );
   return `${args.container ? `${args.container}.` : ""}${readable}${tail}`;
}

/**
 * The table-segment endings Publisher gives the names it chooses: every
 * readable name (`__p<8 hex>`, above, a `scope: version`
 * one's included), and the names from before readable names, a package's
 * own (`__p<8 hex>`) and a version's own (`__v<version>_<8 hex>`), which
 * tables built then still carry until their next build. Those tables carry no mark
 * and are built without a probe, since no other package's name ends that
 * way. An author's `name=` spelled with one could be another package's
 * default name, which that package would then build over (and the other way
 * round), so it is refused: at load (an invalid `name=`), and again at build
 * (run/table_ownership.ts). Case-insensitive, as DuckDB, MySQL and SQL
 * Server resolve names.
 */
const RESERVED_TABLE_SUFFIX = /__(?:p[0-9a-f]{8}|v[a-z0-9_]*_[0-9a-f]{8})$/i;

/**
 * One segment of an author's table path (a container's schema, dataset or
 * project, or an exact table name): letters, digits, underscores and hyphens.
 * The path is inlined bare into DDL, so a quote, backtick, `;`, `$` or
 * whitespace is out. Hyphens and leading digits are in, for hyphenated
 * BigQuery project ids (`my-proj.mydataset.events`). It must match the
 * control plane's `PhysicalTableName` grammar, or the two services disagree
 * on which names are legal.
 */
const NAME_SEGMENT = /^[A-Za-z0-9_-]+$/;

/**
 * Whether every dot-separated segment of `path` is a {@link NAME_SEGMENT}:
 * the one rule for a container (`#(materialize)`, `#@ persist` and
 * `#(rollup)` alike, `namespace=` included) and for an exact table name. An
 * empty path, or an empty segment, is not one.
 */
export function isPlainNamePath(path: string): boolean {
   return path.split(".").every((segment) => NAME_SEGMENT.test(segment));
}

/**
 * Why a `name=` as written can name no table: a
 * value that is not quoted text (`name=123`), an empty one (`name=""`), or
 * one with more than three dot-separated segments, more than any warehouse
 * reads (`catalog.schema.table`). An omitted `name=` gets the readable
 * default, so it is never a problem here.
 */
export function writtenNameProblem(
   tag: {
      has(key: string): boolean;
      scalarType(key: string): string | undefined;
   },
   name: string | undefined,
): string | undefined {
   if (!tag.has("name")) return undefined;
   if (tag.scalarType("name") !== "string") {
      return 'its name= is not quoted text; write the table name in quotes, as name="orders_daily", or leave name= out for the default name';
   }
   if (name === undefined || name === "") {
      return 'its name= is empty; write the table name, as name="orders_daily", or leave name= out for the default name';
   }
   if (name.split(".").length > 3) {
      return `its name= "${name}" has more than three dot-separated segments; write at most catalog.schema.table, as name="analytics.orders_daily"`;
   }
   return undefined;
}

/**
 * Why an author's exact table `name=` (`#(materialize)` or `#@ persist`) is
 * invalid, or undefined: it is not a {@link isPlainNamePath} (it is inlined
 * into DDL), or its table segment ends the way Publisher names its own
 * tables (`__p<hash>`, `__v<version>_<hash>`), so it could be another
 * package's table. A rollup's leaf is not an exact name but the readable
 * prefix of a name Publisher gives it ({@link isReadablePrefix}).
 */
export function tableNameProblem(name: string): string | undefined {
   if (!isPlainNamePath(name)) {
      return (
         `its name= "${name}" is not a plain identifier path: dot-separated ` +
         "segments of letters, digits, underscores and hyphens, since the " +
         "name is inlined into the table's DDL"
      );
   }
   if (hasReservedTableSuffix(name)) {
      return (
         `its name= "${name}" ends the way Publisher names a package's or a ` +
         "version's own tables (__p<hash>, __v<version>_<hash>), so it could " +
         "be another package's table; give it another name="
      );
   }
   return undefined;
}

/**
 * Whether a rollup `name=`'s leaf is written as Publisher writes it into the
 * readable prefix of the table's name, lowercased only: one the name would
 * rewrite (a space, punctuation, a leading digit, `__`) is refused rather
 * than changed without notice.
 */
export function isReadablePrefix(leaf: string): boolean {
   return readableSegment(leaf) === leaf.toLowerCase();
}

/** Whether `name`'s table segment ends the way Publisher's own names do. */
export function hasReservedTableSuffix(name: string): boolean {
   return RESERVED_TABLE_SUFFIX.test(name.slice(name.lastIndexOf(".") + 1));
}

/**
 * A written table name split for comparison: its last segment, the table,
 * and the container before it, if any (`main.t` → `main`, `t`).
 */
export function tableNameParts(name: string): {
   container?: string;
   leaf: string;
} {
   const dot = name.lastIndexOf(".");
   return dot < 0
      ? { leaf: name }
      : { container: name.slice(0, dot), leaf: name.slice(dot + 1) };
}

/**
 * Whether two written table names, on one connection or destination, may be
 * one table: the same table segment, and containers of which the shorter is
 * a segment-wise suffix of the longer. A name written with fewer containers
 * is placed in the connection's defaults, which cannot be told from here
 * (`main.t` and `t` are one table on DuckDB, `proj.ds.t` and `ds.t` on
 * BigQuery, `DB.S.T` and `S.T` on Snowflake), so it meets any name that
 * ends the same way: the conservative answer, since a missed one serves one
 * source the other's rows. Compared as given; the caller folds case where
 * the destination does.
 */
export function tableNamesMeet(a: string, b: string): boolean {
   const x = a.split(".");
   const y = b.split(".");
   const [shorter, longer] = x.length <= y.length ? [x, y] : [y, x];
   const offset = longer.length - shorter.length;
   return shorter.every((segment, i) => segment === longer[offset + i]);
}

/**
 * Whether `sql` reads the table `table` (a manifest's table path) by its whole
 * reference: not as the tail of another schema's path, nor as the head of a
 * longer one.
 */
export function readsTable(sql: string, table: string): boolean {
   const escaped = table.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
   return new RegExp(`(?<![\\w.])${escaped}(?![\\w.])`).test(sql);
}
