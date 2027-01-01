// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One package-level golden case, the golden-capture reporter of the
 * package-case runner (src/test_helpers/conformance/package_runner.ts): a
 * package loaded through the real production path (Environment,
 * `Package.create` in the load worker, the package's own build plan and
 * bindings), its plan compiled again on this thread to read the internals,
 * every planned table built and bound, and a fixed query set run live, then
 * served.
 *
 * It writes up to four goldens under `<area>/<case>`:
 *
 *  - `.plan.json`: the wire build plan (what the plan endpoint returns, its
 *    SQL as fingerprints), the internal `MaterializePlan`s and rollup plans,
 *    the gate outcomes and findings, and the load warnings;
 *  - `.build.sql`: each planned source's address, compiler key, address and
 *    build SQL, in build order, then every generated build file (companions,
 *    build copies, level files, rollup and view companions);
 *  - `.serve.json`: per query and switch, what answered (path report, skip
 *    reasons), whether it equals live, and the access record's governance
 *    fields; plus the bind's verdicts and warnings;
 *  - `.served.txt`: the files generated while serving (the served copy,
 *    the rollup and view variants), when there are any.
 */

import type { GivenValue } from "@malloydata/malloy";
import { unrecordedAudit } from "../../../src/service/governance/access_record";
import { COMPILE_ROOT } from "../../../src/service/core/compile_root";
import { compilePackageBuildPlan } from "../../../src/service/materialization/plan/build_plan_compile";
import { QueryPrivileges } from "../../../src/service/query/model_query_request";
import {
   rowDifference,
   type Row,
} from "../../../src/test_helpers/conformance/answer_difference";
import { installSettings } from "../../../src/test_helpers/settings_env";
import {
   type loadFixture,
   type Outcome,
   PackageCaseLoadError,
   runPackageCase,
   type Switch,
} from "../../../src/test_helpers/conformance/package_runner";
import {
   addressesOf,
   fixedTextAddresses,
   GeneratedFiles,
   internalPlans,
   learnAddresses,
   recordingOverlays,
   renderBuild,
   sqlFingerprint,
} from "./capture";
import { Normalizer } from "./normalize";
import { heldModel } from "../../../src/test_helpers/spec_environment";

/** One query a case runs, live and served. */
export interface GoldenQuery {
   name: string;
   malloy: string;
   /** The model file it runs in (default the case's first file). */
   model?: string;
   givens?: Record<string, unknown>;
}

export interface GoldenCase {
   /** The golden path stem, `<area>/<case>`. */
   stem: string;
   title: string;
   /** The package's files (models, data, `publisher.json`). */
   files: Record<string, string>;
   /** The sources whose rows a data file holds, not SQL (rows_as_files.ts). */
   rowsInFiles?: readonly string[];
   /** The model queries run in by default. */
   entry: string;
   queries: GoldenQuery[];
   /**
    * Settings beyond the harness's, such as
    * `PUBLISHER_PERSIST_ADDRESS_INCLUDES_DESTINATION`.
    * A case with any loads in a load pool of its own.
    */
   env?: Record<string, string>;
}

/** The goldens a case produced, by file suffix; undefined when it has none. */
export type CaseGoldens = Record<
   "plan.json" | "build.sql" | "serve.json" | "served.txt",
   string | undefined
>;

const SWITCHES: Switch[] = ["on"];

/** Install the case's settings; returns the restore. */
function settingsFor(c: GoldenCase): () => void {
   return installSettings({
      env: {
         ...c.env,
      },
   }).restore;
}

/** The first line of an error, normalised. */
function firstLine(normalizer: Normalizer, error: string): string {
   return normalizer.text(error.split("\n")[0]).slice(0, 400);
}

/** Load, plan, build, bind and query one case, and render its goldens. */
export async function runCase(c: GoldenCase): Promise<CaseGoldens> {
   const normalizer = new Normalizer();
   const buildFiles = new GeneratedFiles();
   const servedFiles = new GeneratedFiles();
   let plan: Record<string, unknown> = {};
   let addresses: ReturnType<typeof addressesOf> = [];
   let run: Awaited<ReturnType<typeof runPackageCase>>;
   try {
      run = await runPackageCase({
         package: c.files,
         rowsInFiles: c.rowsInFiles,
         queries: c.queries.map((q) => ({
            ...q,
            model: q.model ?? c.entry,
            givens: q.givens as Record<string, GivenValue> | undefined,
         })),
         settings: () => settingsFor(c),
         passes: SWITCHES,
         // A load worker reads its settings at spawn: a case with settings
         // of its own plans in a pool made under them, and the next case's
         // first load picks a pool made under its own.
         freshPool: c.env !== undefined,
         bindOptions: { includeRollups: true },
         afterLive: async (loader) => {
            normalizer.addRoot(loader.root);
            const pkg = loader.pkg;
            normalizer.addRoot(pkg.getPackagePath(), "<pkg>");
            normalizer.addRoot(COMPILE_ROOT, "<pkg>");
            const loadWarnings =
               pkg.getPackageMetadata({ accessRuleWarnings: true }).warnings ??
               [];
            // The one plan, every kind's entries (a content address that
            // moved in it fails these goldens), less its `indexes`, which
            // index_upstreams.golden.json pins.
            const { indexes: _indexes, ...wirePlan } = pkg.getBuildPlan();

            // The plan again, on this thread, for the internals and the generated text.
            let compiled:
               | Awaited<ReturnType<typeof compilePackageBuildPlan>>
               | undefined;
            let planError: string | undefined;
            try {
               compiled = await recordingOverlays(buildFiles, () =>
                  compilePackageBuildPlan(pkg),
               );
            } catch (error) {
               planError =
                  error instanceof Error ? error.message : String(error);
            }
            // Each address under fixed connection identities: the same on
            // every machine, whatever path the package's sandbox reads.
            addresses = compiled
               ? addressesOf(
                    compiled,
                    await fixedTextAddresses(
                       compiled,
                       await pkg.storedAddressPort(),
                    ),
                 )
               : [];
            learnAddresses(normalizer, addresses);

            plan = {
               wirePlan: {
                  ...wirePlan,
                  sources: Object.fromEntries(
                     Object.entries(wirePlan.sources).map(([id, s]) => [
                        id,
                        { ...s, sql: sqlFingerprint(normalizer, s.sql) },
                     ]),
                  ),
               },
               buildPlanUnavailable: pkg.isBuildPlanUnavailable() || undefined,
               planError: planError && firstLine(normalizer, planError),
               internal: compiled ? internalPlans(compiled) : undefined,
               loadWarnings,
            };
         },
         // Build and bind, recording what the served copy generates.
         aroundBind: (bind) => recordingOverlays(servedFiles, bind),
         serve: async (fixture, q, live, on) => ({
            switch: on,
            ...(await recordingOverlays(servedFiles, () =>
               serveOne(fixture.pkg, q.model, q, live),
            )),
         }),
      });
   } catch (error) {
      if (!(error instanceof PackageCaseLoadError)) throw error;
      return {
         "plan.json": JSON.stringify(
            { loadError: error.message.split("\n")[0] },
            null,
            2,
         ),
         "build.sql": undefined,
         "serve.json": undefined,
         "served.txt": undefined,
      };
   }
   const { fixture } = run;
   const serve = {
      bind: {
         built: fixture.built,
         buildErrors: Object.fromEntries(
            Object.entries(fixture.buildErrors).map(([k, v]) => [
               k,
               firstLine(normalizer, v),
            ]),
         ),
         verdicts: fixture.verdicts,
         warnings: fixture.warnings,
      },
      queries: run.served
         .flatMap((p) => p.results)
         .map((q) => fingerprintTableSql(normalizer, q)),
   };
   return {
      "plan.json": normalizer.json(plan),
      "build.sql": renderBuild(
         `${c.title}: build plan`,
         normalizer,
         addresses,
         buildFiles,
      ),
      "serve.json": normalizer.json(serve),
      "served.txt": servedFiles.render(
         normalizer,
         `${c.title}: files generated while serving`,
      ),
   };
}

/**
 * A served query with its path's `servedBy.tableSql` as a fingerprint, as the
 * plan golden keeps its SQL: the build SQL's text is the build golden's, so a
 * change in how the compiler formats SQL does not churn every serve golden.
 */
function fingerprintTableSql(normalizer: Normalizer, query: unknown): unknown {
   const path = (query as { path?: unknown } | undefined)?.path as
      | { servedBy?: { tableSql?: unknown } & Record<string, unknown> }
      | undefined;
   if (path?.servedBy?.tableSql === undefined) return query;
   return {
      ...(query as Record<string, unknown>),
      path: {
         ...path,
         servedBy: {
            ...path.servedBy,
            tableSql: sqlFingerprint(normalizer, path.servedBy.tableSql),
         },
      },
   };
}

/** One served query: what answered, against live, and the access record's governance fields. */
async function serveOne(
   pkg: Awaited<ReturnType<typeof loadFixture>>["pkg"],
   modelPath: string,
   q: GoldenQuery,
   live: Outcome,
): Promise<Record<string, unknown>> {
   const head = {
      query: q.name,
      malloy: q.malloy,
      ...(q.givens ? { givens: Object.keys(q.givens).sort() } : {}),
   };
   const model = await heldModel(pkg, modelPath);
   if (!model) return { ...head, error: `${modelPath} did not load` };
   const audit = unrecordedAudit();
   try {
      const result = await model.runQuery(
         audit,
         {
            query: q.malloy,
            ...(q.givens
               ? { givens: q.givens as Record<string, GivenValue> }
               : {}),
         } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      const rows = result.compactResult as unknown as Row[];
      const summary = audit.summary;
      return {
         ...head,
         servedBy: result.path?.servedBy?.kind ?? "live",
         servedFrom: result.servedFrom ?? null,
         ...("error" in live
            ? { liveError: live.error.split("\n")[0].slice(0, 400) }
            : {
                 equalToLive:
                    rowDifference(live.answer.rows, rows) === undefined,
              }),
         path: result.path,
         access: {
            source: summary?.source,
            decision: summary?.decision,
            gates: summary?.gates,
            givenNames: summary?.givenNames,
            gateGivenNames: summary?.gateGivenNames,
            fieldsRead: summary?.fieldsRead,
            fieldsReadComplete: summary?.fieldsReadComplete,
            shape: summary?.shape,
            // The record's `path` is the path report's compact copy, kept above.
            pathUnavailable: audit.pathUnavailable,
         },
      };
   } catch (error) {
      return {
         ...head,
         error: (error instanceof Error ? error.message : String(error))
            .split("\n")[0]
            .slice(0, 400),
         access: { decision: audit.summary?.decision },
      };
   }
}
