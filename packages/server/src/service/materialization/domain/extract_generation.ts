// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's builds as data and pure rules (docs/extracts.md, "Building a
 * generation", "Incremental extracts", "Manifest entries"):
 *
 * - {@link PlannedExtract}: one extract as its package plans it, the shape
 *   that crosses from the package's binding to the build plan, the run and
 *   `/status`;
 * - {@link autoGeneration}: the generation a standalone run writes, one past
 *   every generation its manifest store, the destination's tables and the
 *   catalog's tagged snapshots know;
 * - {@link extractManifestEntry}: the entry a build reports for the
 *   generation it wrote, `extract` and `dataAsOf` included.
 *
 * Pure: no I/O, no clock (an instant is passed in).
 */

import type { components } from "../../../api";
import type { ComparedColumn } from "./real_tables";
import type { BuildInstruction, ManifestEntry } from "./types";
import type { TableKind } from "./vocabulary";
import type { MarkRule } from "./watermark";
import { nextGeneration } from "./generation";

type ExtractPlanWire = components["schemas"]["ExtractPlan"];
type ExtractFields = components["schemas"]["ExtractManifestFields"];
type ExtractFinding = components["schemas"]["ExtractFinding"];

/** An incremental extract's declaration (`refresh="incremental"`). */
interface ExtractIncremental {
   /** `watermark=`: the output column the delta is bounded on. */
   watermark: string;
   /** `merge_key=`: the output column a delta's rows replace by; absent, a range replace. */
   mergeKey?: string;
   /** `lookback=` on a temporal watermark, in seconds: how far below the high-water mark a delta starts. */
   lookbackSeconds?: number;
   /** `lookback=` on a numeric watermark, in its own units, as written. */
   lookbackNumber?: string;
}

/** One output column of an extract query. */
export interface ExtractColumn {
   name: string;
   /** Its Malloy type (`string`, `number`, `date`, `timestamp`, …). */
   type: string;
   /**
    * Its origin's own type, lower case, when the plan has it: a type Malloy
    * has no type for (`sql native`, such as BigQuery's `datetime`), or the
    * describe's. Decides a watermark's literal (run/warehouse_sql.ts).
    */
   originType?: string;
   /** An array column's element type, as Malloy types it. */
   elementType?: string;
}

/**
 * One extract as its package plans it: plain data, read by the wire plan,
 * the run and `/status`. `refusal` set means it was refused at load (its
 * readers answer `EXTRACT_REFUSED`) and is never built.
 */
export interface PlannedExtract {
   /** Its plan entry's `sourceEntityId`: its content address. */
   sourceEntityId: string;
   /** `<queryName>@<modelPath>`. */
   sourceID: string;
   /** `<connection>.<name>`, as `into=` names it. */
   target: string;
   /** The managed connection `into=` names. */
   connection: string;
   /** The table name `into=` names on it, as written. */
   table: string;
   /** `<name>__x<16 hex>`, lower case. */
   address: string;
   /** How its target is named: a named query's name, `s.v` for a view, `s` for a query-shaped source. */
   queryName: string;
   /** What it annotates: a named query, a view, or a query-shaped source; absent, a named query. */
   targetKind?: "query" | "view" | "source";
   /** A view's or a query-shaped source's source. */
   sourceName?: string;
   /** A view target's view. */
   viewName?: string;
   /**
    * A named query target's source: the one its compiled query reads
    * (`structRef`), as the query path names a `queryName` run's source.
    * Never on the wire.
    */
   runTargetSource?: string;
   /** How a message names it: its query, or a view as `s.v`; absent, `queryName`. */
   label?: string;
   /** Package-relative path of the file that declares it. */
   modelPath: string;
   /**
    * The `## query_metadata` of the file that declares it, as a query
    * against that file reads it (`Model.getDeclaredQueryMetadata`): its
    * origin reads carry it over the package's. Never on the wire.
    */
   modelQueryMetadata?: Record<string, string>;
   /**
    * The `#@ query_metadata` of the source it reads (`sourceName`, else a
    * named query's `runTargetSource`), as a query against that source
    * reads it (`Model.getDeclaredSourceQueryMetadata`): over its file's.
    * Never on the wire.
    */
   sourceQueryMetadata?: Record<string, string>;
   /** 0-based line of its declaration. */
   line: number;
   /** The storage destination over its connection's catalog, when one is configured. */
   destination?: { name: string; schema: string };
   /** The connection its query's SQL runs on (its origin). */
   originConnection: string;
   /** The origin connection's dialect. */
   originDialect: string;
   /** The extract query's SQL, in the origin's dialect. */
   sql: string;
   columns: ExtractColumn[];
   /**
    * Of each output column that its query carries unchanged (`reads/access_terms.ts`),
    * the columns that it is. Absent when its query could not be read. Never on the wire.
    */
   carries?: Record<string, ComparedColumn[]>;
   /**
    * The targets of the package's own extracts it reads (a chained extract,
    * built from their copies), lower case. Empty for one read from an origin.
    */
   upstreams: string[];
   /** The upstreams' addresses, by target: what its SQL names until a build renames them. */
   upstreamAddresses: Record<string, string>;
   /**
    * The definitions its query reads, transitively, by name and declaring
    * file, with each one's text as its scan read it: what decides which of
    * the package's stored tables it reads. Never on the wire.
    */
   reads?: { name: string; modelPath: string; text: string }[];
   /**
    * Its query as a query statement runs it (`<expression>`, no name): what
    * a build over stored tables routes. Never on the wire.
    */
   queryExpression?: string;
   /**
    * The views its compiled query reaches, each by its declaring source and
    * file, and whether as a call at its head or any other way
    * (model/ir/extract_view_reads.ts): what decides whether a stored view's table can
    * answer it. Absent when its model could not be read. Never on the wire.
    */
   viewReads?: {
      modelPath: string;
      source: string;
      view: string;
      head: boolean;
      other: boolean;
      /** The compiled query cannot locate it: decided from the text instead. */
      unlocated?: boolean;
   }[];
   /**
    * Each relation its own query reaches, by input key (`inputKey`): what a
    * build of it reads. The served models read its target instead, so they
    * do not say. Absent when its model could not be read. Never on the wire.
    */
   inputs?: string[];
   /**
    * The sources its compiled query reads with an argument other than their
    * default, by name and file, with those parameters, and the query-shaped
    * sources each read is inside (model/ir/extract_view_reads.ts). A stored
    * table holds the rows of the defaults. Never on the wire.
    */
   argumentReads?: {
      modelPath: string;
      source: string;
      arguments: string[];
      within: { modelPath: string; source: string }[];
   }[];
   /**
    * The queries its compiled query runs, itself first, and the sources each
    * reads by name (model/ir/extract_view_reads.ts, `sourceReadsOf`): what
    * decides which stored tables it reads only inside another one's. Absent
    * when its model could not be read. Never on the wire.
    */
   sourceReads?: {
      reads: { is: string[]; mayBe: string[]; runs?: number }[];
   }[];
   /**
    * The tables its compiled query reads, with the columns of each and, for one
    * read whole, all of its columns (`tableColumnsOf`): what decides whether a
    * database types them all. Never on the wire.
    */
   tableReads?: {
      connectionName: string;
      table: string;
      columns: readonly string[] | "all";
      tableColumns?: string[];
   }[];
   /**
    * Its query passes an argument and does not compile, so which rows it asks
    * for is not known: for the query itself, or only because its origin does
    * not answer now. Its copy is withheld when it reads a stored table, and
    * for an origin that does not answer, when its text may ask the table's
    * source for another value than its default.
    */
   argumentsUnread?: "query" | "origin";
   /** What kept its query from being read, for `argumentsUnread`. Never on the wire. */
   unreadWhy?: string;
   /**
    * Its query does not compile now, and these are the extracts it copies
    * (`<connection>.<name>`, lower case): its copy is withheld with one of
    * theirs. Never on the wire.
    */
   copiesUnread?: string[];
   /**
    * The package's stored tables its query reads (a `#(materialize)` or
    * `#@ persist` source, a `#(rollup)` rollup's base, a `#@ persist` view it
    * calls or query it reads): its build reads their tables, never its
    * origin's raw rows, and waits for them (docs/extracts.md, "An extract
    * over a stored source"). Set from the build plan.
    */
   storedUpstreams?: StoredUpstreamPlan[];
   incremental?: ExtractIncremental;
   /** `freshness.window=`, as written, and in seconds. */
   freshnessWindow?: string;
   freshnessWindowSeconds?: number;
   freshnessMaxSeconds?: number;
   /** The columns declared to compare exactly once extracted. */
   exactCompare: string[];
   /**
    * Its `#(extract)`'s `query_metadata`: its origin reads carry it over the
    * package's. Never on the wire.
    */
   queryMetadata?: Record<string, string>;
   /**
    * The package-file patterns its address hashes (a CSV in the package),
    * as written: its build checks it read the files its load hashed
    * (`ExtractBuildContext.packageFilesChanged`). Never on the wire.
    */
   packageFiles?: string[];
   /**
    * The identity of each connection its query reads, as its address hashes
    * it (extracts/extract_connection_identity.ts, never a credential), or
    * null for one that has none: its build checks that each still leads
    * there (`ExtractBuildContext.originChanged`). Never on the wire.
    */
   readsFrom?: Readonly<Record<string, string | null>>;
   /**
    * A `freshness.max=` with no `freshness.window=` of its own, which the
    * package default window bounds. Never on the wire.
    */
   packageWindowMax?: ExtractPackageWindowMax;
   /** Why it was refused at load, when it was. */
   refusal?: {
      code: string;
      message: string;
      why?: string;
      /** For the author and the operator: what the message leaves out. */
      detail?: string;
      /** Who can repair it, for the 409 of its readers, where that is known. */
      fixedBy?: components["schemas"]["LoadFinding"]["fixedBy"];
      fix?: ExtractFinding["fix"];
      /**
       * Set while it is not decided, and planned again until it is: its
       * `build` waits, or its readers too (`read`, 503). Never on the wire.
       */
      undecided?: "build" | "read";
   };
}

/** An extract's `freshness.max=` that the package default window bounds. */
export interface ExtractPackageWindowMax {
   /** How a finding names the declaration, as `#(extract) on <q>`. */
   subject: string;
   /** `freshness.max=`, as written. */
   max: string;
}

/** A stored table an extract's query reads, as the build plan plans it. */
export interface StoredUpstreamPlan {
   /** Its plan entry's `sourceEntityId`: the table's content address. */
   sourceEntityId: string;
   /** Its plan entry's `sourceID`, the build graph's node. */
   sourceID: string;
   /** How a message names it: the source, `s.v` for a view, the query. */
   label: string;
   origin: Exclude<TableKind, "pair">;
   /**
    * The query reads its rows only through other stored definitions here,
    * whose own tables hold what they took from it: a build waits for its
    * table, and need not read it.
    */
   nested?: true;
}

/**
 * Whether `table` (a path as a build reads it) names an extract's address:
 * `<target>__x<16 hex>`, or `<target>__xrefused` for one refused at load,
 * any case. A reader compiles to it and no build writes it. Told by the name
 * alone, so a package that reads another package's extract by its address
 * is told the same.
 */
export function namesExtractAddress(table: string): boolean {
   return /__x(?:[0-9a-f]{16}|refused)"?$/i.test(table);
}

/** The address that `table`, a path as {@link namesExtractAddress} takes it, names. */
export function extractAddressIn(table: string): string | undefined {
   if (!namesExtractAddress(table)) return undefined;
   return /[^."]+(?="?$)/.exec(table)?.[0].toLowerCase();
}

/**
 * Whether `table` is named as some extract's generation table:
 * `<target>__x<16 hex>__g<n>`, any case.
 */
export function namesExtractGeneration(table: string | undefined): boolean {
   return /__x[0-9a-f]{16}__g[1-9][0-9]*$/i.test(table ?? "");
}

/**
 * Every extract table a statement or its text names, qualified up to
 * `catalog.schema.`: an address (`<target>__x<16 hex>`, or `__xrefused`
 * for one refused at load) or a generation of one (`…__g<n>`).
 */
export const EXTRACT_TABLE_NAME =
   /(?:[A-Za-z0-9_]+\.){0,2}[A-Za-z0-9_]+__x(?:[0-9a-f]{16}|refused)(?:__g[0-9]+)?\b/g;

/** What every generation table of `address` begins with: `<address>__g`. */
export function generationPrefix(address: string): string {
   return `${address}__g`;
}

/** The table a generation of `address` is written to: `<address>__g<generation>`. */
export function generationTable(address: string, generation: number): string {
   return `${generationPrefix(address)}${generation}`;
}

/**
 * The generation `table` is a table of (`<address>__g<n>`, lower case, no
 * leading zero), or undefined when it is not one of `address`'s.
 */
export function tableGeneration(
   table: string | undefined,
   address: string,
): number | undefined {
   const prefix = generationPrefix(address);
   if (typeof table !== "string" || !table.startsWith(prefix)) {
      return undefined;
   }
   const digits = table.slice(prefix.length);
   if (!/^[1-9][0-9]*$/.test(digits)) return undefined;
   const n = Number(digits);
   return Number.isSafeInteger(n) ? n : undefined;
}

/** What one extract instruction builds, once checked. */
export interface ExtractBuildOrder {
   instruction: BuildInstruction;
   planned: PlannedExtract;
   generation: number;
   /** `full` writes a new table; `incremental` commits a delta onto its base's. */
   mode: "full" | "incremental";
   /** For `incremental`, the generation whose table it commits onto. */
   base?: number;
   /** The table it writes, or commits onto. */
   table: string;
   /**
    * For a `full` order of an incremental extract, why it does not extend a
    * prior generation: the step counter's `reason` (one vocabulary with a
    * stored table's). Absent on a host's order, which says only what to build.
    */
   fullReason?: ExtractFullReason;
   /**
    * For `incremental`, the base generation as its echoed entry names it
    * (`extract.base.entry`), checked against this version's plan: the
    * snapshot it extends, which the build checks is the table's head.
    */
   baseEntry?: EchoedGeneration;
   /**
    * For a chained extract, each upstream generation the host echoed
    * (`extract.upstreams`), by upstream target (lower case), checked against
    * this version's plan. An upstream built in the same run is read at the
    * generation that run wrote instead.
    */
   upstreamEntries: Record<string, EchoedGeneration>;
}

/**
 * Why an auto-mode build of an incremental extract writes a full generation:
 * the first build (`no_boundary`), a reseed asked for (`forced`), a chained
 * extract (`upstream_generation_skipped`, {@link readsUpstream}), a prior
 * generation that is no longer its table's head (`head_mismatch`), or one
 * whose table the destination no longer lists (`base_snapshot_missing`).
 */
type ExtractFullReason =
   | "no_boundary"
   | "forced"
   | "upstream_generation_skipped"
   | "head_mismatch"
   | "base_snapshot_missing";

/** A generation as an echoed manifest entry names it, once checked. */
export interface EchoedGeneration {
   target: string;
   address: string;
   generation: number;
   /** The table it is read from: its own, or its base's for an incremental one. */
   table: string;
   /** The snapshot it is read at: every generation names one. */
   snapshot: number;
   /** For an incremental generation, the generation whose table it shares. */
   base?: number;
   dataAsOf?: string;
}

/**
 * The generation an auto-mode build of `address` writes: one past the
 * highest it finds in its manifest store (`stored`), in a listing of the
 * destination schema (`listed`, table names), and among the catalog's
 * tagged snapshots (`tagged`, which see an incremental generation, which
 * adds no table), so a generation a crashed run wrote but never recorded is
 * skipped rather than written again.
 */
export function autoGeneration(
   address: string,
   known: {
      stored: readonly number[];
      listed: readonly string[];
      tagged: readonly number[];
   },
): number {
   const listed = known.listed.flatMap((t) => {
      const g = tableGeneration(t.toLowerCase(), address);
      return g === undefined ? [] : [g];
   });
   return nextGeneration([...known.stored, ...listed, ...known.tagged]);
}

/**
 * Whether `planned` reads an upstream the package builds: another extract
 * (a chained extract) or a stored table. Such an extract always builds a
 * full generation, `refresh="incremental"` or not: a delta from its own mark
 * would never see an upstream row restated, deleted or landed late below
 * that mark, nor an upstream reseeded, so it would serve wrong answers
 * until rebuilt.
 */
export const readsUpstream = (
   planned: Pick<PlannedExtract, "upstreams" | "storedUpstreams">,
): boolean =>
   planned.upstreams.length > 0 || (planned.storedUpstreams?.length ?? 0) > 0;

/**
 * How an auto-mode build of `planned` builds its next generation: an
 * incremental extract with a prior generation of its address (`prior`, its
 * newest recorded entry) whose table the destination still holds commits a
 * delta onto that table, extending that generation; anything else (the
 * first build, a reseed, an extract that is not incremental, one that reads
 * an upstream, {@link readsUpstream}) writes a full generation. Whether the
 * prior is still the table's head is the build's check, inside its
 * transaction. A full generation of an incremental extract says why
 * (`reason`): a prior whose table the destination no longer holds is
 * `base_snapshot_missing`, checked before `notHead` (the prior is no longer
 * its table's head, or a newer generation is tagged), `head_mismatch`, since
 * a table that is gone has no head to read.
 */
export function autoMode(
   planned: PlannedExtract,
   prior: EchoedGeneration | undefined,
   options: {
      reseed: boolean;
      tableHeld: (table: string) => boolean;
      notHead?: boolean;
   },
):
   | { mode: "full"; reason?: ExtractFullReason }
   | { mode: "incremental"; base: number } {
   if (!planned.incremental) return { mode: "full" };
   if (readsUpstream(planned)) {
      return { mode: "full", reason: "upstream_generation_skipped" };
   }
   if (options.reseed) return { mode: "full", reason: "forced" };
   if (!prior) return { mode: "full", reason: "no_boundary" };
   if (!options.tableHeld(prior.table)) {
      return { mode: "full", reason: "base_snapshot_missing" };
   }
   if (options.notHead) return { mode: "full", reason: "head_mismatch" };
   return { mode: "incremental", base: prior.generation };
}

/**
 * A chained extract's `dataAsOf`: the oldest of the upstream generations it
 * read, so its age is never younger than the rows it was built from.
 */
export function chainedDataAsOf(
   upstreams: readonly string[],
): string | undefined {
   let oldest: { text: string; at: number } | undefined;
   for (const text of upstreams) {
      const at = Date.parse(text);
      if (Number.isNaN(at)) return undefined;
      if (!oldest || at < oldest.at) oldest = { text, at };
   }
   return oldest?.text;
}

/** One `extract.upstreams` entry: what a build read in its query's place. */
type ExtractUpstream = NonNullable<ExtractFields["upstreams"]>[number];

/**
 * `storedTable` on an extract's build event: its table's live Parquet files,
 * and their bytes (data and delete files) as the catalog records them. Read
 * by run/stored_table_facts.ts.
 */
export interface StoredTableFacts {
   files: number;
   bytes: number;
}

/** What a build of one generation reports, to become its manifest entry. */
export interface ExtractBuildOutcome {
   order: ExtractBuildOrder;
   /** When the rows it holds were read: the build's start, or its upstreams' oldest. */
   dataAsOf: string;
   builtAt: string;
   /** The snapshot the build committed. */
   snapshot: number;
   /** The high-water mark an incremental extract's table reached. */
   watermark?: string;
   /** The rule that placed the boundary an incremental generation recorded. */
   markRule?: MarkRule;
   /** Each upstream the build read: another extract's generation, or a stored table. */
   upstreams?: ExtractUpstream[];
   schema: { name: string; type: string }[];
   rowCount: number | null;
   /** Warehouse bytes the build's origin read scanned, when the warehouse reported them. */
   readBytes?: number;
   buildDurationMs: number;
   /** The table's files and bytes after the build, for its build event; absent when unread. */
   storedTable?: StoredTableFacts;
}

/**
 * The manifest entry of a built generation: the ordinary entry, plus
 * `extract` and the `dataAsOf` an extract's entry always carries. An
 * incremental generation carries its `snapshot`; a full one does not (its
 * build's snapshot is found by its tag, extract_snapshots.ts).
 */
export function extractManifestEntry(
   outcome: ExtractBuildOutcome,
): ManifestEntry {
   const { order } = outcome;
   const { planned } = order;
   const extract: ExtractFields = {
      target: planned.target,
      address: planned.address,
      // Every generation names the snapshot it is read at: a full one the
      // snapshot that created its table, an incremental one the snapshot
      // holding its delta, beside the generation it extends.
      snapshot: outcome.snapshot,
      ...(order.mode === "incremental" && order.base !== undefined
         ? { base: { generation: order.base } }
         : {}),
      ...(outcome.watermark !== undefined
         ? { watermark: outcome.watermark }
         : {}),
      ...(outcome.markRule ? { markRule: outcome.markRule } : {}),
      ...(outcome.upstreams && outcome.upstreams.length > 0
         ? { upstreams: outcome.upstreams }
         : {}),
   };
   return {
      sourceEntityId: planned.sourceEntityId,
      sourceName: planned.queryName,
      generation: order.generation,
      origin: extractOriginOf(planned),
      materializedTableId: order.instruction.materializedTableId,
      physicalTableName: order.table,
      connectionName: planned.originConnection,
      destination: planned.destination!.name,
      schema: outcome.schema.map((c) => ({ name: c.name, type: c.type })),
      rowCount: outcome.rowCount,
      // Null is "not reported": a chained build reads no warehouse, and a
      // delta's read reports none.
      queryCostBytes: outcome.readBytes ?? null,
      buildDurationMs: outcome.buildDurationMs,
      builtAt: outcome.builtAt,
      dataAsOf: outcome.dataAsOf,
      extract,
   };
}

/**
 * The target's form, as the wire names it (`ExtractPlan`, a finding's
 * `location`, `/status`): exactly one of `queryName`, `sourceName` and
 * `viewName`, or `sourceName`.
 */
export function extractTargetFormOf(
   planned: Pick<
      PlannedExtract,
      "queryName" | "targetKind" | "sourceName" | "viewName"
   >,
):
   | { queryName: string }
   | { sourceName: string; viewName: string }
   | { sourceName: string } {
   if (
      planned.targetKind === "view" &&
      planned.sourceName &&
      planned.viewName
   ) {
      return { sourceName: planned.sourceName, viewName: planned.viewName };
   }
   if (planned.targetKind === "source" && planned.sourceName) {
      return { sourceName: planned.sourceName };
   }
   return { queryName: planned.queryName };
}

/**
 * The plan's mechanism for an extract (`origin` in v0): `query` for a named
 * query, `view` for a view, `materialize` for a query-shaped source.
 */
export function extractOriginOf(
   planned: Pick<PlannedExtract, "targetKind">,
): NonNullable<components["schemas"]["RefusedSource"]["origin"]> {
   return planned.targetKind === "view"
      ? "view"
      : planned.targetKind === "source"
        ? "materialize"
        : "query";
}

/** An extract's plan entry's `extract` block (`ExtractPlan`). */
export function extractPlanWire(planned: PlannedExtract): ExtractPlanWire {
   return {
      target: planned.target,
      address: planned.address,
      ...extractTargetFormOf(planned),
      modelPath: planned.modelPath,
      exactCompare: [...planned.exactCompare],
   };
}

/** A load refusal as the `ExtractFinding` `/status` and the plan carry. */
export function extractFindingOf(
   planned: PlannedExtract,
): ExtractFinding | undefined {
   const refusal = planned.refusal;
   if (!refusal) return undefined;
   return {
      code: refusal.code as ExtractFinding["code"],
      severity: "error",
      location: {
         file: planned.modelPath,
         line: planned.line,
         ...extractTargetFormOf(planned),
      },
      message: refusal.message,
      why: refusal.why ?? "",
      ...(refusal.detail !== undefined ? { detail: refusal.detail } : {}),
      fix: refusal.fix ?? [],
      into: extractIntoOf(planned),
   };
}

/** The target an extract's `into=` names, as its findings carry it. */
export function extractIntoOf(
   planned: Pick<PlannedExtract, "connection" | "table">,
): NonNullable<ExtractFinding["into"]> {
   return { connection: planned.connection, table: planned.table };
}

/**
 * `planned` with each extract after every extract of the package it reads
 * (a chained extract after its upstreams), otherwise in the order given. An
 * extract in a cycle (which its compile refuses) keeps its place after the
 * rest of the cycle.
 */
export function extractsInBuildOrder<
   T extends Pick<PlannedExtract, "target" | "upstreams">,
>(planned: readonly T[]): T[] {
   const byTarget = new Map(planned.map((p) => [p.target.toLowerCase(), p]));
   const ordered: T[] = [];
   const seen = new Set<T>();
   const visit = (p: T): void => {
      if (seen.has(p)) return;
      seen.add(p);
      for (const u of p.upstreams) {
         const upstream = byTarget.get(u.toLowerCase());
         if (upstream) visit(upstream);
      }
      ordered.push(p);
   };
   for (const p of planned) visit(p);
   return ordered;
}
