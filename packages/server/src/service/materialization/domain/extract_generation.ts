// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's builds as data and pure rules (docs/extracts.md, "Building a
 * generation", "Incremental extracts", "Manifest entries"):
 *
 * - {@link PlannedExtract}: one extract as its package plans it, the shape
 *   that crosses from the package's binding to the build plan, the run and
 *   `/status`;
 * - {@link checkExtractInstructions}: which of a host's instructions build an
 *   extract, each held to the contract (a generation, its table's name, its
 *   destination, its mode and base) or refused with a 400's text;
 * - {@link autoGeneration}: the generation a standalone run writes, one past
 *   every generation its manifest store, the destination's tables and the
 *   catalog's tagged snapshots know;
 * - {@link extractManifestEntry}: the entry a build reports for the
 *   generation it wrote, `extract` and `dataAsOf` included.
 *
 * Pure: no I/O, no clock (an instant is passed in).
 */

import type { components } from "../../../api";
import type { BuildInstruction, ManifestEntry } from "./types";

type ExtractPlanWire = components["schemas"]["ExtractPlan"];
type ExtractFields = components["schemas"]["ExtractManifestFields"];
type ExtractFinding = components["schemas"]["ExtractFinding"];

/** An incremental extract's declaration (`refresh="incremental"`). */
export interface ExtractIncremental {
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
   /** `<name>__x<16 hex>`, lower case. */
   address: string;
   queryName: string;
   /** How a message names it: its query, or a view as `s.v`; absent, `queryName`. */
   label?: string;
   /** Package-relative path of the file that declares it. */
   modelPath: string;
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
    * The targets of the package's own extracts it reads (a chained extract,
    * built from their copies), lower case. Empty for one read from an origin.
    */
   upstreams: string[];
   /** The upstreams' addresses, by target: what its SQL names until a build renames them. */
   upstreamAddresses: Record<string, string>;
   incremental?: ExtractIncremental;
   /** `freshness.window=`, as written, and in seconds. */
   freshnessWindow?: string;
   freshnessWindowSeconds?: number;
   freshnessMaxSeconds?: number;
   /** The columns declared to compare exactly once extracted. */
   exactCompare: string[];
   /** Why it was refused at load, when it was. */
   refusal?: {
      code: string;
      message: string;
      why?: string;
      fix?: ExtractFinding["fix"];
   };
}

/** The table a generation of `address` is written to: `<address>__g<generation>`. */
export function generationTable(address: string, generation: number): string {
   return `${address}__g${generation}`;
}

/**
 * The generation `table` is a table of (`<address>__g<n>`, lower case, no
 * leading zero), or undefined when it is not one of `address`'s.
 */
export function tableGeneration(
   table: string | undefined,
   address: string,
): number | undefined {
   const prefix = `${address}__g`;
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

const isGeneration = (n: unknown): n is number =>
   typeof n === "number" && Number.isSafeInteger(n) && n >= 1;

/**
 * An echoed manifest entry of an extract's generation, read against what
 * this version plans for it (`expected`): the generation it names, its table
 * by the name rule (`<address>__g<generation>`, or with `extract.snapshot`
 * its base's `<address>__g<base.generation>`, the base before it), its
 * destination, and its address and target. A problem is the text of a 400.
 */
export function readEchoedGeneration(
   entry: ManifestEntry | undefined,
   expected: { target: string; address: string; destination: string },
): EchoedGeneration | { problem: string } {
   const x = entry?.extract;
   if (!entry || !x) {
      return { problem: "it is not an extract's manifest entry (no extract)" };
   }
   if (
      typeof x.target !== "string" ||
      x.target.toLowerCase() !== expected.target.toLowerCase()
   ) {
      return {
         problem: `its extract.target ${String(x.target)} is not ${expected.target}`,
      };
   }
   if (x.address !== expected.address) {
      return {
         problem: `its extract.address ${String(x.address)} is not this version's plan's, ${expected.address}`,
      };
   }
   if (!isGeneration(x.generation)) {
      return {
         problem: `its extract.generation ${String(x.generation)} is not an integer of 1 or more`,
      };
   }
   const snapshot = x.snapshot;
   const base = x.base?.generation;
   if (snapshot === undefined) {
      return {
         problem:
            "it names no snapshot: every generation's entry names the snapshot it is read at",
      };
   }
   if (
      typeof snapshot !== "number" ||
      !Number.isSafeInteger(snapshot) ||
      snapshot < 0
   ) {
      return {
         problem: `its extract.snapshot ${String(snapshot)} is not a DuckLake snapshot id`,
      };
   }
   if (x.base !== undefined && (!isGeneration(base) || base >= x.generation)) {
      return {
         problem: `its extract.base.generation ${String(base)} is not a generation before ${x.generation}`,
      };
   }
   // A full generation is read from its own table. An incremental one is
   // read from the table of the full generation its chain of bases starts
   // at: `<address>__g<k>`, k no later than its base (k is its base itself
   // when the base is full).
   let table: string;
   if (base === undefined) {
      table = generationTable(expected.address, x.generation);
      if (entry.physicalTableName !== table) {
         return {
            problem: `it names the table ${String(entry.physicalTableName)}, where generation ${x.generation} is written to ${table}`,
         };
      }
   } else {
      const k = tableGeneration(entry.physicalTableName, expected.address);
      if (k === undefined || k > base) {
         return {
            problem: `it names the table ${String(entry.physicalTableName)}, where incremental generation ${x.generation} is read from ${expected.address}__g<n>, the table of a generation no later than its base ${base}`,
         };
      }
      table = entry.physicalTableName;
   }
   if (
      (entry.storageDestinationName ?? "").toLowerCase() !==
      expected.destination.toLowerCase()
   ) {
      return {
         problem: `it names destination ${String(entry.storageDestinationName)}, not ${expected.destination}, the storage destination over the target's catalog`,
      };
   }
   return {
      target: expected.target,
      address: expected.address,
      generation: x.generation,
      table,
      snapshot,
      ...(base !== undefined ? { base } : {}),
      ...(entry.dataAsOf !== undefined ? { dataAsOf: entry.dataAsOf } : {}),
   };
}

/**
 * A host's instructions, split: those whose `sourceEntityId` is an extract's
 * plan entry, each checked against the contract, and the rest, untouched.
 * Every problem found is listed in `problems` (each the text of a 400):
 * an extract's instruction with no `extract`, or one that is not an
 * extract's with one; a generation that is not an integer of 1 or more; a
 * table name that is not exactly `<address>__g<generation>`, bare (its
 * base's for an incremental generation); a destination that is not the one
 * over the target connection's catalog; an `incremental` mode on an extract
 * that does not declare it, or with no base before its generation, or with
 * `reseed`; two instructions for one extract; an extract refused at load.
 */
export function checkExtractInstructions(
   instructions: readonly BuildInstruction[],
   planned: readonly PlannedExtract[],
): {
   extracts: ExtractBuildOrder[];
   others: BuildInstruction[];
   problems: string[];
} {
   const byEntity = new Map(planned.map((p) => [p.sourceEntityId, p]));
   const extracts: ExtractBuildOrder[] = [];
   const others: BuildInstruction[] = [];
   const problems: string[] = [];
   const seen = new Set<string>();
   for (const instruction of instructions) {
      const p = byEntity.get(instruction.sourceEntityId);
      if (!p) {
         if (instruction.extract !== undefined) {
            problems.push(
               `buildInstructions for '${instruction.sourceEntityId}' carry extract, which only an extract's instruction takes: it is not an extract's plan entry`,
            );
         }
         others.push(instruction);
         continue;
      }
      const at = `buildInstructions for extract ${p.target} ('${p.sourceEntityId}')`;
      if (seen.has(p.sourceEntityId)) {
         problems.push(
            `${at} appear more than once: a run builds one generation of an extract`,
         );
         continue;
      }
      seen.add(p.sourceEntityId);
      const checked = checkExtractInstruction(instruction, p, planned);
      if (typeof checked === "string") problems.push(`${at} ${checked}`);
      else extracts.push(checked);
   }
   return { extracts, others, problems };
}

/** One extract's instruction as an order, or what is wrong with it. */
function checkExtractInstruction(
   instruction: BuildInstruction,
   p: PlannedExtract,
   planned: readonly PlannedExtract[],
): ExtractBuildOrder | string {
   const extract = instruction.extract;
   if (p.refusal) {
      return `name an extract refused when the package loaded (${p.refusal.code}): it is never built`;
   }
   if (extract === undefined) {
      return "carry no extract: an extract's instruction names the generation it builds, as extract: {generation: <n>}";
   }
   if (!isGeneration(extract.generation)) {
      return `name generation ${String(extract.generation)}, which is not an integer of 1 or more`;
   }
   const generation = extract.generation;
   const mode = extract.mode ?? "full";
   if (mode !== "full" && mode !== "incremental") {
      return `name mode ${String(mode)}, where an extract's build is full or incremental`;
   }
   const base = checkMode(instruction, p, mode);
   if (typeof base === "string") return base;
   // An incremental generation's table is its base entry's, checked below.
   if (
      mode === "full" &&
      instruction.physicalTableName !== generationTable(p.address, generation)
   ) {
      return `name the table ${instruction.physicalTableName}, where generation ${generation} is written to ${generationTable(p.address, generation)}, bare: it is written in the destination's destinationSchema`;
   }
   if (!p.destination) {
      return `cannot build: no storage destination builds extracts for ${p.connection}`;
   }
   if (
      (instruction.destination ?? "").toLowerCase() !==
      p.destination.name.toLowerCase()
   ) {
      return `name destination ${String(instruction.destination)}, where it is built in ${p.destination.name}, the storage destination over ${p.connection}'s catalog`;
   }
   if (
      instruction.realization !== undefined &&
      instruction.realization !== "COPY"
   ) {
      return `name realization ${instruction.realization}`;
   }
   // Where it starts from: the base generation's entry, and each upstream
   // generation's, as the host echoes them, held to this version's plan.
   let baseEntry: EchoedGeneration | undefined;
   if (mode === "incremental") {
      const read = readEchoedGeneration(extract.base?.entry, {
         target: p.target,
         address: p.address,
         destination: p.destination.name,
      });
      if ("problem" in read) {
         return `carry a base.entry that does not hold: ${read.problem}`;
      }
      if (read.generation !== base) {
         return `carry a base.entry of generation ${read.generation}, not base generation ${String(base)}`;
      }
      if (instruction.physicalTableName !== read.table) {
         return `name the table ${instruction.physicalTableName}, where an incremental generation commits onto its base's table, ${read.table}, bare: it is written in the destination's destinationSchema`;
      }
      baseEntry = read;
   }
   const upstreamEntries = checkUpstreamEntries(
      extract.upstreams ?? [],
      p,
      planned,
   );
   if (typeof upstreamEntries === "string") return upstreamEntries;
   return {
      instruction,
      planned: p,
      generation,
      mode,
      ...(base !== undefined ? { base } : {}),
      table: instruction.physicalTableName,
      ...(baseEntry ? { baseEntry } : {}),
      upstreamEntries,
   };
}

/** An incremental instruction's base generation, undefined for a full one, or what is wrong. */
function checkMode(
   instruction: BuildInstruction,
   p: PlannedExtract,
   mode: "full" | "incremental",
): number | undefined | string {
   const extract = instruction.extract!;
   if (mode === "full") {
      return extract.base !== undefined
         ? "name a base generation for a full generation: only an incremental one has a base"
         : undefined;
   }
   if (!p.incremental) {
      return 'ask for an incremental generation of an extract that does not declare refresh="incremental"';
   }
   if (instruction.reseed === true) {
      return "ask for an incremental generation and a reseed: a reseed builds a full generation";
   }
   if (!isGeneration(extract.base?.generation)) {
      return "ask for an incremental generation with no base generation: name the generation whose table it commits onto, as base: {generation: <n>}";
   }
   const base = extract.base!.generation;
   if (base >= extract.generation) {
      return `name base generation ${base}, which is not before generation ${extract.generation}`;
   }
   return base;
}

/** A chained extract's echoed upstream entries, by upstream target (lower case), or what is wrong. */
function checkUpstreamEntries(
   entries: readonly ManifestEntry[],
   p: PlannedExtract,
   planned: readonly PlannedExtract[],
): Record<string, EchoedGeneration> | string {
   const out: Record<string, EchoedGeneration> = {};
   for (const entry of entries) {
      const target = String(entry?.extract?.target ?? "").toLowerCase();
      const upstream = planned.find((u) => u.target.toLowerCase() === target);
      if (!p.upstreams.includes(target) || !upstream) {
         return `carry an upstreams entry for ${String(entry?.extract?.target)}, which ${p.target} does not read`;
      }
      if (out[target]) {
         return `carry two upstreams entries for ${upstream.target}`;
      }
      if (!upstream.destination) {
         return `carry an upstreams entry for ${upstream.target}, which no storage destination builds`;
      }
      const read = readEchoedGeneration(entry, {
         target: upstream.target,
         address: upstream.address,
         destination: upstream.destination.name,
      });
      if ("problem" in read) {
         return `carry an upstreams entry for ${upstream.target} that does not hold: ${read.problem}`;
      }
      out[target] = read;
   }
   return out;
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
   return (
      Math.max(
         0,
         ...known.stored.filter(isGeneration),
         ...listed,
         ...known.tagged.filter(isGeneration),
      ) + 1
   );
}

/** A generation an earlier build wrote, as its manifest entry recorded it. */
/**
 * How an auto-mode build of `planned` builds its next generation: an
 * incremental extract with a prior generation of its address (`prior`, its
 * newest recorded entry) whose table the destination still holds commits a
 * delta onto that table, extending that generation; anything else (the
 * first build, a reseed, an extract that is not incremental) writes a full
 * generation. Whether the prior is still the table's head is the build's
 * check, inside its transaction.
 */
export function autoMode(
   planned: PlannedExtract,
   prior: EchoedGeneration | undefined,
   options: { reseed: boolean; tableHeld: (table: string) => boolean },
): { mode: "full" } | { mode: "incremental"; base: number } {
   if (!planned.incremental || options.reseed || !prior) {
      return { mode: "full" };
   }
   if (!options.tableHeld(prior.table)) return { mode: "full" };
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
   /** Each upstream generation a chained extract read. */
   upstreams?: { target: string; generation: number }[];
   schema: { name: string; type: string }[];
   rowCount: number | null;
   buildDurationMs: number;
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
      generation: order.generation,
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
      ...(outcome.upstreams && outcome.upstreams.length > 0
         ? { upstreams: outcome.upstreams }
         : {}),
   };
   return {
      sourceEntityId: planned.sourceEntityId,
      sourceName: planned.queryName,
      origin: "query",
      materializedTableId: order.instruction.materializedTableId,
      physicalTableName: order.table,
      connectionName: planned.originConnection,
      storageDestinationName: planned.destination!.name,
      schema: outcome.schema.map((c) => ({ name: c.name, type: c.type })),
      rowCount: outcome.rowCount,
      buildDurationMs: outcome.buildDurationMs,
      builtAt: outcome.builtAt,
      dataAsOf: outcome.dataAsOf,
      extract,
   };
}

/** An extract's plan entry's `extract` block (`ExtractPlan`). */
export function extractPlanWire(planned: PlannedExtract): ExtractPlanWire {
   return {
      target: planned.target,
      address: planned.address,
      queryName: planned.queryName,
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
         queryName: planned.queryName,
      },
      message: refusal.message,
      why: refusal.why ?? "",
      fix: refusal.fix ?? [],
   };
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
