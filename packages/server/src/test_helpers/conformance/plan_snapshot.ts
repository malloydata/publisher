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
import { compileRunPlan } from "../../service/materialization/run/run_plan";
import { deriveSelfInstructions } from "../../service/materialization/run/run_instructions";
import { installSettings } from "../settings_env";
import { freshLoadPool } from "./package_runner";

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
   gate?: string;
   /** Whether the planned source is a `.sql()` source (`sql_select`). */
   sqlSelect?: boolean;
   /** The table an auto-run with no prior entry names it. */
   tableName?: string;
   /** The planned sources its build reads (the wire graph's `dependsOn`). */
   dependsOn: string[];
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
   /** The load failed: its malformed findings are in `findings`. */
   loadFailed: boolean;
   /** The package loaded, and no build plan could be derived. */
   planUnavailable: boolean;
   sources: Record<string, SnapshotSource>;
   refused: Record<string, { name: string; reason: string; message?: string }>;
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
}

/** The label a staged path is written as in a snapshot. */
const PKG = "<pkg>";

/** `text` with the staged package's path, in every spelling, as `<pkg>`. */
function normalizer(pkgDir: string): (text: string) => string {
   const forms = new Set<string>();
   for (const dir of [pkgDir, fs.realpathSync(pkgDir)]) {
      forms.add(pathToFileURL(dir).href);
      forms.add(dir);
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
}): Promise<PlanSnapshot> {
   const envPath = path.join(args.stage, "env");
   const pkgDir = path.join(envPath, "pkg");
   fs.rmSync(envPath, { recursive: true, force: true });
   fs.mkdirSync(envPath, { recursive: true });
   fs.cpSync(args.packageDir, pkgDir, { recursive: true });
   const norm = normalizer(pkgDir);
   const restoreSettings = installSettings({
      env: { PERSIST_STORAGE_MODE: "on", PUBLISHER_MATERIALIZE: "true" },
   }).restore;
   const restoreTypes = recordConnectionsAsForConformanceHarness({
      duckdb: "postgres",
   });
   let env: Environment | undefined;
   const snapshot: PlanSnapshot = {
      publisherVersion: publisherVersion(),
      loadFailed: false,
      planUnavailable: false,
      sources: {},
      refused: {},
      omittedSources: [],
      omittedFiles: [],
      findings: [],
      declarations: declarationsIn(pkgDir),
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
      const wire = pkg.getBuildPlan();
      if (!wire) {
         snapshot.planUnavailable = true;
         return snapshot;
      }
      const { runPlan } = await compileRunPlan(pkg);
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
            ...(table?.gate ? { gate: table.gate.classification } : {}),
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
         };
      }
      for (const [sourceID, r] of Object.entries(wire.refusedSources ?? {})) {
         snapshot.refused[norm(sourceID)] = {
            name: r.name,
            reason: r.reason,
            ...(r.message ? { message: norm(r.message) } : {}),
         };
      }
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

/** Each extension a `.malloy` file under `pkgDir` declares (see `declarations`). */
function declarationsIn(pkgDir: string): Record<string, string> {
   const out: Record<string, string> = {};
   const declaration =
      /^\s*source:\s*([A-Za-z_]\w*)\s*(?:\([^)]*\))?\s+is\s+([A-Za-z_]\w*)\s*(?:extend\b|$)/gm;
   const walk = (dir: string) => {
      for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
         const full = path.join(dir, entry.name);
         if (entry.isDirectory()) {
            walk(full);
         } else if (entry.name.endsWith(".malloy")) {
            const modelPath = path
               .relative(pkgDir, full)
               .split(path.sep)
               .join("/");
            for (const m of fs
               .readFileSync(full, "utf8")
               .matchAll(declaration)) {
               out[`${modelPath}#${m[1]}`] = m[2];
            }
         }
      }
   };
   walk(pkgDir);
   return out;
}
