// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One package's build plan as data, for the plan-diff (`plan_diff.ts`): the
 * package loaded through the real production path (Environment, the load
 * worker's plan), its plan compiled again on this thread for the internals,
 * and every fact the diff compares, keyed by `sourceID`.
 *
 * Each side of a plan-diff runs this in its own Publisher checkout (the
 * conformance runner's `--plan-snapshot`), over the SAME staged directory, so
 * a connection digest that reads the package's path is the same on both
 * sides and the content addresses are comparable as they are.
 *
 * A package whose load fails is a snapshot too: its refusal text, one line
 * per malformed finding, is what the diff compares.
 */

import * as fs from "fs";
import * as path from "path";
import { pathToFileURL } from "url";
import { BadRequestError } from "../../errors";
import { recordConnectionsAsForConformanceHarness } from "../../service/connection_type";
import { Environment } from "../../service/environment";
import { parsePackageName } from "../../service/identity";
import { compilerBuildId } from "../../service/materialization/plan/addressing";
import {
   collectIncrementalDeclarations,
   compileRunPlan,
} from "../../service/materialization/run/run_plan";
import { deriveSelfInstructions } from "../../service/materialization/run/run_instructions";
import { installSettings } from "../settings_env";
import { freshLoadPool } from "./package_runner";

/**
 * The settings a snapshot plans under: whether a `storage=` address folds in
 * its destination (`persist.addressIncludesDestination`, default the
 * deployment's), which changes the addresses of the tables planned.
 */
export interface SnapshotProfile {
   addressIncludesDestination?: boolean;
}

/**
 * A profile from its command-line spelling, `address-dest=<true|false>`,
 * optional; throws on anything else.
 */
export function parseProfile(text: string): SnapshotProfile {
   const profile: SnapshotProfile = {};
   for (const part of text
      .split(",")
      .map((p) => p.trim())
      .filter(Boolean)) {
      const [key, value] = part.split("=");
      if (key === "address-dest" && (value === "true" || value === "false")) {
         profile.addressIncludesDestination = value === "true";
      } else {
         throw new Error(
            `unknown profile part "${part}": use address-dest=<true|false>`,
         );
      }
   }
   return profile;
}

/** One planned source, as the diff compares it. */
export interface SnapshotSource {
   name: string;
   /** The wire `origin` (`persist`, `materialize`, `rollup`, ...). */
   origin: string;
   /** The planned table's kind, from the compiled plan. */
   kind?: string;
   modelPath?: string;
   sourceEntityId: string;
   compilerKey?: string;
   /** The wire `sql`, whole. */
   sql: string;
   annotationFields?: unknown;
   freshness?: unknown;
   refresh?: unknown;
   /** The gate classification. */
   /** The gate outcome: classification, `attributed`, `inheritedRowFilter`. */
   gate?: unknown;
   /** The wire `queryMetadata`. */
   queryMetadata?: unknown;
   /** `storage` for a `storage=` source, else `database`. */
   tier?: string;
   /** The string reads its build compares (a stacked build's). */
   stringReads?: unknown;
   /** Its resolved incremental declaration, when it has one. */
   incremental?: unknown;
   /** The eligibility marks: kept by its own gate, and holding only ungated rows. */
   gateKept?: boolean;
   ungated?: boolean;
   /** Whether the planned source is a `.sql()` source (`sql_select`). */
   sqlSelect?: boolean;
   /** The table an auto-run with no prior entry names it. */
   tableName?: string;
   /** The planned sources its build reads (the wire graph's `dependsOn`). */
   dependsOn: string[];
   /** A rollup's base source and grain (the wire `preaggregate`). */
   rollupOf?: { base: string; grain: string[] };
}

/** A refused source, as the diff compares it. */
export interface SnapshotRefusal {
   name: string;
   reason: string;
   tier?: string;
   message?: string;
   /**
    * The other refused sources at its address with the same reason, for a
    * database table: the refusal it shares (its table is served to every
    * source on it).
    */
   sharedWith?: string[];
}

/** A finding or warning, as the diff compares it. */
export interface SnapshotFinding {
   code: string;
   subject?: string;
   message: string;
   /** `malformed` (the load failed on it) or the warning's severity. */
   tier: string;
}

export interface PlanSnapshot {
   /** The Publisher release that planned it. */
   publisherVersion: string;
   /**
    * The planner that planned `#@ persist` sources: `v1`, Malloy core's
    * persistence walk, or `v2`, the native persist leg. The plan-diff's
    * expected classes hold only from a `v1` base to a `v2` candidate.
    */
   persistLeg?: "v1" | "v2";
   /** The load failed: its malformed findings are in `findings`. */
   loadFailed: boolean;
   /** The package loaded, and no build plan could be derived. */
   planUnavailable: boolean;
   sources: Record<string, SnapshotSource>;
   refused: Record<string, SnapshotRefusal>;
   omittedSources: { sourceID: string; reason: string }[];
   omittedFiles: { file: string; reason: string }[];
   findings: SnapshotFinding[];
   /**
    * Each source a model file declares as an extension of another
    * (`source: name is base`, optionally `extend { … }`), keyed
    * `<model path>#<name>`, to its base's name: read from the files' text,
    * so it is there when the load fails too. The plan-diff reads it to tell
    * an extension from an unrelated source that shares an address.
    */
   declarations?: Record<string, string>;
   /** The model files another file of the package imports, by model path. */
   importedFiles?: string[];
   /** Each model file's imports, by model path (resolved to model paths). */
   imports?: Record<string, string[]>;
   /**
    * Each model file's `##` layer text for the facts a file's layers set:
    * its model-level lines that name `freshness`, and those that name
    * `queryMetadata`, joined, by model path. Lets the plan-diff tell a fact
    * that moved to another file's layers from one that moved otherwise.
    */
   layers?: Record<string, { freshness: string; queryMetadata: string }>;
   /**
    * Each measure a `#@` line naming `preaggregate` annotates, as
    * `<source>.<measure>`, read from the files' text: the plan-diff reads it
    * to tell a finding a `#@ preaggregate` line raised from one a
    * `#(rollup)` line did, since both are worded as `#(rollup)`'s.
    */
   preaggregateMeasures?: string[];
   /**
    * Each grain a `#@ preaggregate` line declares, by its source: the
    * dimensions sorted, read from the files' text. E11 accepts a newly
    * planned rollup only at one of these.
    */
   preaggregateGrains?: Record<string, string[][]>;
   /**
    * Each source the package's models declare, by sourceID, to the leg that
    * owns its table under the ownership rule (`tableOwnerOf`): recorded by a
    * planner that has the rule, absent otherwise. E1 is claimed only for a
    * source this records as `none`, owning no table of its own.
    */
   tableOwners?: Record<string, string>;
   /**
    * Each source the package's models declare with a parameter left
    * unbound, by its sourceID (`<name>@<declaring file>`, normalized), to
    * those parameters' names: read from the compiled models. E13 is claimed
    * only for a source this records on either side.
    */
   unboundParameters?: Record<string, string[]>;
}

/** The label a staged path is written as in a snapshot. */
const PKG = "<pkg>";

/**
 * `text` with the staged package's path, in every spelling (a path or a file
 * URL, through any symlink, plain or escaped in JSON), as `<pkg>`.
 */
export function normalizer(pkgDir: string): (text: string) => string {
   const forms = new Set<string>();
   let real = pkgDir;
   try {
      real = fs.realpathSync(pkgDir);
   } catch {
      // Gone: its own spelling is the only one to match.
   }
   for (const dir of [pkgDir, real]) {
      for (const form of [pathToFileURL(dir).href, dir]) {
         forms.add(form);
         forms.add(JSON.stringify(form).slice(1, -1));
      }
   }
   const ordered = [...forms].sort((a, b) => b.length - a.length);
   return (text) => ordered.reduce((t, f) => t.split(f).join(PKG), text);
}

/**
 * A load's refusal text as findings: one `model: message. [code]` line per
 * malformed finding.
 */
function loadFailureFindings(message: string): SnapshotFinding[] {
   return message
      .split("\n")
      .map((line) => line.trim())
      .filter((line) => line.length > 0)
      .map((line) => {
         const coded = /^(.*)\s\[([a-z0-9-]+)\]$/.exec(line);
         return {
            code: coded?.[2] ?? "load-failure",
            message: coded?.[1] ?? line,
            tier: "malformed",
         };
      });
}

/** The Publisher release of this checkout. */
function publisherVersion(): string {
   const manifest = path.resolve(import.meta.dir, "../../../package.json");
   return (JSON.parse(fs.readFileSync(manifest, "utf8")) as { version: string })
      .version;
}

/**
 * Plan the package at `packageDir`, staged as `<stage>/env/pkg` (the stage is
 * emptied first), and return its snapshot. Planned as the v1 cutover runner
 * plans: `storage=` on, materialization v2 on, the package sandbox standing
 * in for a warehouse the `storage=` gate admits.
 */
export async function planSnapshot(args: {
   packageDir: string;
   stage: string;
   /** The settings profile to plan under (see {@link SnapshotProfile}). */
   profile?: SnapshotProfile;
}): Promise<PlanSnapshot> {
   const snapshot = await planStaged(args);
   // Every fact names the package as `<pkg>`, including one recorded with
   // the path in it (a string read's upstream is `name@<file URL>`), so a
   // snapshot reads the same from any stage, run or machine.
   const norm = normalizer(path.join(args.stage, "env", "pkg"));
   return JSON.parse(norm(JSON.stringify(snapshot))) as PlanSnapshot;
}

async function planStaged(args: {
   packageDir: string;
   stage: string;
   profile?: SnapshotProfile;
}): Promise<PlanSnapshot> {
   const envPath = path.join(args.stage, "env");
   const pkgDir = path.join(envPath, "pkg");
   fs.rmSync(envPath, { recursive: true, force: true });
   fs.mkdirSync(envPath, { recursive: true });
   fs.cpSync(args.packageDir, pkgDir, { recursive: true });
   const norm = normalizer(pkgDir);
   const restoreSettings = installSettings({
      env: {
         ...(args.profile?.addressIncludesDestination !== undefined
            ? {
                 PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION: String(
                    args.profile.addressIncludesDestination,
                 ),
              }
            : {}),
      },
   }).restore;
   const restoreTypes = recordConnectionsAsForConformanceHarness({
      duckdb: "postgres",
   });
   let env: Environment | undefined;
   const snapshot: PlanSnapshot = {
      publisherVersion: publisherVersion(),
      // The persist leg and its companion are the one `#@ persist` planner
      // left; kept on the snapshot so a plan-diff against an older one
      // knows which pair of planners it compares.
      persistLeg: "v2",
      loadFailed: false,
      planUnavailable: false,
      sources: {},
      refused: {},
      omittedSources: [],
      omittedFiles: [],
      findings: [],
      declarations: declarationsIn(pkgDir),
      importedFiles: importedFilesIn(pkgDir),
      imports: importsIn(pkgDir),
      layers: layersIn(pkgDir),
      preaggregateMeasures: preaggregateMeasuresIn(pkgDir),
      preaggregateGrains: preaggregateGrainsIn(pkgDir),
   };
   try {
      await freshLoadPool();
      env = await Environment.create("plan_diff", envPath, []);
      try {
         await env.addPackage("pkg");
      } catch (error) {
         if (!(error instanceof BadRequestError)) throw error;
         snapshot.loadFailed = true;
         snapshot.findings = loadFailureFindings(norm(error.message));
         return snapshot;
      }
      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      snapshot.findings = (pkg.getPackageMetadata().warnings ?? []).map(
         (w) => ({
            code: w.code ?? "",
            ...(w.subject !== undefined ? { subject: w.subject } : {}),
            message: norm(w.message ?? ""),
            tier: w.severity ?? "warn",
         }),
      );
      const owners = await tableOwnersOf(pkg, norm);
      if (owners) snapshot.tableOwners = owners;
      snapshot.unboundParameters = unboundParametersOf(pkg, norm);
      const wire = pkg.getBuildPlan();
      if (!wire) {
         snapshot.planUnavailable = true;
         return snapshot;
      }
      const { runPlan, packagePlan } = await compileRunPlan(pkg);
      const incremental = collectIncrementalDeclarations(runPlan.tables);
      const gateKept = new Set(packagePlan.sourceEligibility?.gateKept ?? []);
      const ungated = new Set(packagePlan.sourceEligibility?.ungated ?? []);
      const tableNames = autoRunTableNames(runPlan, pkgDir);
      const dependsOn = new Map<string, string[]>();
      for (const graph of wire.graphs ?? []) {
         for (const level of graph.nodes) {
            for (const node of level) {
               dependsOn.set(node.sourceID, node.dependsOn ?? []);
            }
         }
      }
      for (const [sourceID, s] of Object.entries(wire.sources)) {
         const table = runPlan.tables[sourceID];
         let compilerKey: string | undefined;
         try {
            compilerKey = table
               ? compilerBuildId(table.source, table.target)
               : undefined;
         } catch {
            compilerKey = undefined;
         }
         snapshot.sources[norm(sourceID)] = {
            name: s.name,
            origin: s.origin ?? "persist",
            ...(table?.kind ? { kind: table.kind } : {}),
            ...(s.modelPath ? { modelPath: s.modelPath } : {}),
            sourceEntityId: s.sourceEntityId,
            ...(compilerKey ? { compilerKey } : {}),
            sql: norm(s.sql),
            ...(s.annotationFields
               ? { annotationFields: s.annotationFields }
               : {}),
            freshness: s.freshness ?? null,
            refresh: s.refresh ?? null,
            ...(table?.gate
               ? {
                    gate: {
                       classification: table.gate.classification,
                       attributed: table.gate.attributed,
                       inheritedRowFilter:
                          table.gate.inheritedRowFilter ?? false,
                    },
                 }
               : {}),
            queryMetadata: s.queryMetadata ?? null,
            tier: (s.annotationFields as { storage?: string } | undefined)
               ?.storage
               ? "storage"
               : "database",
            stringReads: table?.stringReads ?? null,
            incremental: incremental[sourceID] ?? null,
            gateKept: gateKept.has(sourceID),
            ungated: ungated.has(sourceID),
            ...(table
               ? {
                    sqlSelect:
                       (
                          table.source as unknown as {
                             _sourceDef?: { type?: string };
                          }
                       )._sourceDef?.type === "sql_select",
                 }
               : {}),
            ...(tableNames.has(s.sourceEntityId)
               ? { tableName: tableNames.get(s.sourceEntityId) }
               : {}),
            dependsOn: (dependsOn.get(sourceID) ?? []).map(norm).sort(),
            ...(s.preaggregate
               ? {
                    rollupOf: {
                       base: s.preaggregate.baseSourceName,
                       grain: [...s.preaggregate.grainDimensions].sort(),
                    },
                 }
               : {}),
         };
      }
      for (const [sourceID, r] of Object.entries(wire.refusedSources ?? {})) {
         snapshot.refused[norm(sourceID)] = {
            name: r.name,
            reason: r.reason,
            ...(r.tier ? { tier: r.tier } : {}),
            ...(r.message ? { message: norm(r.message) } : {}),
         };
      }
      addSharedRefusals(snapshot, wire.refusedSources ?? {}, runPlan, norm);
      snapshot.omittedSources = (wire.omittedSources ?? []).map((o) => ({
         sourceID: norm(o.sourceID),
         reason: o.reason,
      }));
      snapshot.omittedFiles = (wire.omittedFiles ?? []).map((o) => ({
         file: norm(o.file),
         reason: o.reason,
      }));
      return snapshot;
   } finally {
      await env?.closeAllConnections().catch(() => {});
      restoreTypes();
      restoreSettings();
   }
}

/**
 * The table an auto-run with no prior manifest entry names each planned
 * address, by `sourceEntityId`; empty when the run would refuse to start.
 */
function autoRunTableNames(
   runPlan: Parameters<typeof deriveSelfInstructions>[0],
   packagePath: string,
): Map<string, string> {
   try {
      const derived = deriveSelfInstructions(
         runPlan,
         undefined,
         {},
         undefined,
         {
            environmentName: "plan_diff",
            packageName: "pkg",
            packagePath,
         },
      );
      return new Map(
         derived.instructions.map((i) => [
            i.sourceEntityId,
            i.physicalTableName,
         ]),
      );
   } catch {
      return new Map();
   }
}

/**
 * Each source the package's models declare, by sourceID, to its table's owner
 * (see `tableOwners`), or undefined when this checkout has no ownership rule.
 * Imported, not named statically, so a base checkout from before the rule
 * still runs this file.
 */
async function tableOwnersOf(
   pkg: {
      getModelPaths(): string[];
      getModel(
         modelPath: string,
      ):
         | { getModelDef(): { contents?: Record<string, unknown> } | undefined }
         | undefined;
   },
   norm: (text: string) => string,
): Promise<Record<string, string> | undefined> {
   let ownerOf: ((def: never, contents: never) => string) | undefined;
   try {
      const rule = "../../service/materialization/plan/declaration";
      ownerOf = ((await import(rule)) as { tableOwnerOf?: typeof ownerOf })
         .tableOwnerOf;
   } catch {
      return undefined;
   }
   if (ownerOf === undefined) return undefined;
   const out: Record<string, string> = {};
   for (const modelPath of pkg.getModelPaths()) {
      const contents = pkg.getModel(modelPath)?.getModelDef()?.contents ?? {};
      for (const def of Object.values(contents)) {
         const id = (def as { sourceID?: unknown; type?: unknown }).sourceID;
         if (
            typeof id !== "string" ||
            (def as { type?: unknown }).type === "query"
         ) {
            continue;
         }
         try {
            out[norm(id)] = ownerOf(def as never, contents as never);
         } catch {
            out[norm(id)] = "unreadable";
         }
      }
   }
   return out;
}

/**
 * Each source the package's models declare with an unbound parameter (see
 * `unboundParameters`): a declared parameter whose value is unset.
 */
function unboundParametersOf(
   pkg: {
      getModelPaths(): string[];
      getModel(
         modelPath: string,
      ):
         | { getModelDef(): { contents?: Record<string, unknown> } | undefined }
         | undefined;
   },
   norm: (text: string) => string,
): Record<string, string[]> {
   const out: Record<string, string[]> = {};
   for (const modelPath of pkg.getModelPaths()) {
      const contents = pkg.getModel(modelPath)?.getModelDef()?.contents ?? {};
      for (const def of Object.values(contents)) {
         const id = (def as { sourceID?: unknown }).sourceID;
         if (typeof id !== "string") continue;
         const parameters = (def as { parameters?: unknown }).parameters;
         if (!parameters || typeof parameters !== "object") continue;
         const unbound = Object.entries(
            parameters as Record<string, { value?: unknown } | null>,
         )
            .filter(([, p]) => p?.value === null || p?.value === undefined)
            .map(([p]) => p);
         if (unbound.length > 0) out[norm(id)] = unbound.sort();
      }
   }
   return out;
}

/**
 * Each measure a `#@` line naming `preaggregate` annotates, as
 * `<source>.<measure>` (see `preaggregateMeasures`): the next field a
 * `name is` declares after the line, in the source last opened above it.
 */
function preaggregateMeasuresIn(pkgDir: string): string[] {
   const out = new Set<string>();
   for (const { text } of modelFiles(pkgDir)) {
      let source: string | undefined;
      let pending = false;
      for (const line of text.split("\n")) {
         const opened =
            /^\s*source:\s*`?([A-Za-z_]\w*)`?\s*(?:\([^)]*\))?\s+is\b/.exec(
               line,
            );
         if (opened) source = opened[1];
         if (/^\s*#@[^\n]*(?:^|[\s{])preaggregate\b/.test(line)) {
            pending = true;
            continue;
         }
         if (!pending || /^\s*#/.test(line)) continue;
         const field = /^\s*(?:measure:\s*)?`?([A-Za-z_]\w*)`?\s+is\b/.exec(
            line,
         );
         if (field && source !== undefined && !opened) {
            out.add(`${source}.${field[1]}`);
            pending = false;
         }
      }
   }
   return [...out].sort();
}

/**
 * Each grain a `#@ preaggregate` line declares, by the source last opened
 * above it (see `preaggregateGrains`): `grain="a, b"` or `grain=["a", "b"]`.
 */
function preaggregateGrainsIn(pkgDir: string): Record<string, string[][]> {
   const out: Record<string, string[][]> = {};
   for (const { text } of modelFiles(pkgDir)) {
      let source: string | undefined;
      for (const line of text.split("\n")) {
         const opened =
            /^\s*source:\s*`?([A-Za-z_]\w*)`?\s*(?:\([^)]*\))?\s+is\b/.exec(
               line,
            );
         if (opened) source = opened[1];
         if (source === undefined) continue;
         if (!/^\s*#@[^\n]*(?:^|[\s{])preaggregate\b/.test(line)) continue;
         const listed = /grain\s*=\s*\[([^\]]*)\]/.exec(line)?.[1];
         const text = /grain\s*=\s*"([^"]*)"/.exec(line)?.[1];
         const dims = (
            listed !== undefined
               ? listed.split(",").map((d) => d.trim().replace(/^"|"$/g, ""))
               : (text ?? "").split(",").map((d) => d.trim())
         )
            .filter((d) => d.length > 0)
            .sort();
         if (dims.length === 0) continue;
         (out[source] ??= []).push(dims);
      }
   }
   return out;
}

/** Each `.malloy` file under `pkgDir`: its model path and text. */
function modelFiles(pkgDir: string): { modelPath: string; text: string }[] {
   const out: { modelPath: string; text: string }[] = [];
   const walk = (dir: string) => {
      for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
         const full = path.join(dir, entry.name);
         if (entry.isDirectory()) walk(full);
         else if (entry.name.endsWith(".malloy")) {
            out.push({
               modelPath: path.relative(pkgDir, full).split(path.sep).join("/"),
               text: fs.readFileSync(full, "utf8"),
            });
         }
      }
   };
   walk(pkgDir);
   return out;
}

/** Each model file's imports, as model paths (see `imports`). */
function importsIn(pkgDir: string): Record<string, string[]> {
   const out: Record<string, string[]> = {};
   for (const { modelPath, text } of modelFiles(pkgDir)) {
      out[modelPath] = [...text.matchAll(/^\s*import\s+"([^"]+\.malloy)"/gm)]
         .map((m) =>
            path.posix.normalize(
               path.posix.join(path.posix.dirname(modelPath), m[1]),
            ),
         )
         .sort();
   }
   return out;
}

/** The model paths another file imports (see `importedFiles`). */
function importedFilesIn(pkgDir: string): string[] {
   return [...new Set(Object.values(importsIn(pkgDir)).flat())].sort();
}

/** Each model file's `##` layer text (see `layers`). */
function layersIn(
   pkgDir: string,
): Record<string, { freshness: string; queryMetadata: string }> {
   const out: Record<string, { freshness: string; queryMetadata: string }> = {};
   for (const { modelPath, text } of modelFiles(pkgDir)) {
      const lines = text
         .split("\n")
         .map((l) => l.trim())
         .filter((l) => l.startsWith("##") && !l.startsWith("##!"));
      out[modelPath] = {
         freshness: lines.filter((l) => l.includes("freshness")).join("\n"),
         queryMetadata: lines
            .filter((l) => l.includes("queryMetadata"))
            .join("\n"),
      };
   }
   return out;
}

/** Each extension a `.malloy` file under `pkgDir` declares (see `declarations`). */
function declarationsIn(pkgDir: string): Record<string, string> {
   const out: Record<string, string> = {};
   const declaration =
      /^\s*source:\s*([A-Za-z_]\w*)\s*(?:\([^)]*\))?\s+is\s+([A-Za-z_]\w*)\s*(?:extend\b|$)/gm;
   for (const { modelPath, text } of modelFiles(pkgDir)) {
      for (const m of text.matchAll(declaration)) {
         out[`${modelPath}#${m[1]}`] = m[2];
      }
   }
   return out;
}

/**
 * Each database-tier refusal's `sharedWith`: the other refused sources at
 * the same address with the same reason (`refuseDatabaseTablesSharedWithARefusal`
 * refuses a source for its table's other source's refusal).
 */
function addSharedRefusals(
   snapshot: PlanSnapshot,
   refused: Record<string, { reason: string; tier?: string }>,
   runPlan: { addresses?: Record<string, string | { unaddressable: string }> },
   norm: (text: string) => string,
): void {
   const addressOf = (id: string) => {
      const a = runPlan.addresses?.[id];
      return typeof a === "string" ? a : undefined;
   };
   for (const [id, r] of Object.entries(refused)) {
      const address = addressOf(id);
      if (r.tier !== "database" || address === undefined) continue;
      const siblings = Object.entries(refused)
         .filter(
            ([other, o]) =>
               other !== id &&
               o.reason === r.reason &&
               addressOf(other) === address,
         )
         .map(([other]) => norm(other))
         .sort();
      if (siblings.length > 0) snapshot.refused[norm(id)].sharedWith = siblings;
   }
}
