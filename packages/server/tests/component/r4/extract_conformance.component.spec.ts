// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The conformance fixture's `extract` variant: every shape that declares a
 * stored source or view (conformance/shapes.ts), rendered as a hand-written
 * `#(extract)` over a managed DuckLake catalog, built by a standalone run and
 * served through the real package path (extract_runner.ts). Each query's
 * answer from the extract must equal the origin's live answer (the same
 * shape with every marker dropped, a package of its own), rows and result
 * metadata, under each column's declared comparison, and an extract must have
 * answered it; where the extract must not answer, it must refuse instead.
 *
 * Each origin is a run of its own (ORIGINS): the package sandbox's DuckDB,
 * and a Postgres database loaded with the same rows (`postgresSeedSql`). A
 * shape whose files read DuckDB SQL of their own runs on DuckDB only. The
 * extract-specific shapes (types, collations, refinements, gates, incremental
 * generations and chains) are extract_shapes.ts, run here per origin too.
 *
 * Opt-in: PUBLISHER_TEST_POSTGRES_URL, for the catalog (and the Postgres
 * origin). Environment switches, as the fixture's: CONFORMANCE_GAPS=run
 * asserts the gaps too; CONFORMANCE_REPORT=1 prints every case's outcome.
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import type { GivenValue } from "@malloydata/malloy";
import {
   type ExtractEnvironment,
   openExtractEnvironment,
} from "../../../src/test_helpers/conformance/extract_runner";
import type { Outcome } from "../../../src/test_helpers/conformance/package_runner";
import { strictRowDifference } from "../../../src/test_helpers/conformance/answer_difference";
import { freshLoadPool } from "../../../src/test_helpers/conformance/package_runner";
import {
   DATA_FILES,
   POSTGRES_RAW_MODEL,
   postgresSeedSql,
} from "./conformance/data";
import {
   EXTRACT_SHAPES,
   type ExtractOrigin,
   type ExtractShape,
} from "./conformance/extract_shapes";
import {
   fieldDifference,
   type Tolerance,
   tolerancesNeeded,
} from "./conformance/field_difference";
import {
   type ConformanceQuery,
   type Expect,
   type Gap,
   hasExtractMarker,
   renderFiles,
   renderLiveFiles,
   type Shape,
   SHAPES,
} from "./conformance/shapes";
import { rowDifference } from "./harness";

setDefaultTimeout(600_000);

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const RUN_GAPS = process.env.CONFORMANCE_GAPS === "run";
const REPORT = process.env.CONFORMANCE_REPORT === "1";
const ORIGINS: ExtractOrigin[] = ["duckdb", "postgres"];

/** A query the variant runs: in which model, what it must do. */
interface Case {
   name: string;
   model: string;
   malloy: string;
   givens?: Record<string, GivenValue>;
   expect: Expect;
   /** For `refused`: text the refusal's message must hold. */
   refusal?: string;
   gap?: Gap;
}

/** One package pair the variant serves: the extract and its live origin. */
interface Unit {
   name: string;
   extract: Record<string, string>;
   live: Record<string, string>;
   cases: Case[];
   /** The whole extract package fails to load with this text in its error. */
   loadRefusal?: string;
   gap?: Gap;
   /** Rounds after the first build: an origin change, a run, the cases again. */
   rounds?: ExtractShape["rounds"];
   /** The run's manifest must hold these, checked after each build. */
   check?: ExtractShape["check"];
}

const reportRows: string[] = [];

function caseOf(
   shape: Shape,
   q: ConformanceQuery & { gaps?: Shape["gaps"] },
): Case {
   const expect =
      (typeof q.expect === "object" ? q.expect.extract : undefined) ??
      "extract";
   return {
      name: q.name,
      model: q.model ?? Object.keys(shape.files)[0],
      malloy: q.malloy,
      ...(q.givens ? { givens: q.givens as Record<string, GivenValue> } : {}),
      expect,
      gap: q.gaps?.extract ?? shape.gaps?.extract,
   };
}

/** The units one origin serves: the corpus's shapes, then the extract shapes. */
function unitsFor(origin: ExtractOrigin): { units: Unit[]; skipped: string[] } {
   const units: Unit[] = [];
   const skipped: string[] = [];
   for (const shape of SHAPES) {
      if (!hasExtractMarker(shape)) continue;
      const ownDuckdb = Object.values(shape.files).some((t) =>
         t.includes("duckdb."),
      );
      if (origin === "postgres" && ownDuckdb) {
         skipped.push(shape.name);
         continue;
      }
      const raw = origin === "postgres" ? POSTGRES_RAW_MODEL : undefined;
      units.push({
         name: shape.name,
         extract: { ...DATA_FILES, ...renderFiles(shape, "extract", raw) },
         live: { ...DATA_FILES, ...renderLiveFiles(shape, raw) },
         cases: shape.queries.map((q) => caseOf(shape, q)),
         gap: shape.gaps?.extract,
      });
   }
   for (const shape of EXTRACT_SHAPES) {
      if (!shape.origins.includes(origin)) continue;
      const files = shape.packages(origin);
      units.push({
         name: shape.name,
         extract: files.extract,
         live: files.live,
         cases: shape.queries.map((q) => ({
            name: q.name,
            model:
               q.model ??
               Object.keys(files.extract).find((f) => f.endsWith(".malloy"))!,
            malloy: q.malloy,
            ...(q.givens ? { givens: q.givens } : {}),
            expect: q.expect ?? "extract",
            ...(q.refusal ? { refusal: q.refusal } : {}),
            gap: q.gap,
         })),
         ...(shape.loadRefusal ? { loadRefusal: shape.loadRefusal } : {}),
         ...(shape.rounds ? { rounds: shape.rounds } : {}),
         ...(shape.check ? { check: shape.check } : {}),
      });
   }
   return { units, skipped };
}

/** Why `served` fails `c` against `live`, or undefined when it passes. */
function failure(c: Case, live: Outcome, served: Outcome): string | undefined {
   if ("error" in live) return `live failed: ${live.error}`;
   if (c.expect === "refused") {
      if (!("error" in served)) {
         return `answered (${served.answer.servedBy}) where it must refuse`;
      }
      if (c.refusal && !served.error.includes(c.refusal)) {
         return `refused, but not with ${c.refusal}: ${served.error}`;
      }
      return undefined;
   }
   if ("error" in served) return `served failed: ${served.error}`;
   const rows =
      rowDifference(live.answer.rows, served.answer.rows) ??
      strictRowDifference(live.answer.rows, served.answer.rows);
   if (rows) return `rows: ${rows}`;
   const fields = fieldDifference(
      live.answer,
      served.answer,
      tolerancesNeeded(live.answer, served.answer),
   );
   if (fields) return `fields: ${fields}`;
   if (
      served.answer.servedBy !== "extract" ||
      served.answer.servedFrom !== "extract"
   ) {
      return `answered by ${served.answer.servedBy} from ${served.answer.servedFrom}, not an extract`;
   }
   return undefined;
}

/** The cases that needed each tolerance. */
const tolerated: Record<Tolerance, string[]> = {
   "number-subtype": [],
   "drill-metadata": [],
};

afterAll(() => {
   if (REPORT) {
      console.log(
         [
            "| origin | shape | query | outcome |",
            "| --- | --- | --- | --- |",
            ...reportRows,
         ].join("\n"),
      );
   }
});

for (const origin of ORIGINS) {
   describe.skipIf(!URL)(`extract conformance [${origin}]`, () => {
      const { units, skipped } = unitsFor(origin);
      let lake: ExtractEnvironment;
      let openError: string | undefined;
      /** By unit: its load error, build problems, and each round's outcomes. */
      const results = new Map<
         string,
         {
            loadError?: string;
            liveLoadError?: string;
            buildProblems: string[];
            rounds: { live: Outcome; served: Outcome }[][];
         }
      >();

      beforeAll(async () => {
         await freshLoadPool();
         try {
            lake = await openExtractEnvironment({
               postgresUrl: URL!,
               postgresOrigin: origin === "postgres",
            });
         } catch (error) {
            openError = error instanceof Error ? error.message : String(error);
            return;
         }
         if (origin === "postgres") await lake.origin(...postgresSeedSql());
         for (const [i, unit] of units.entries()) {
            const pkg = `x${i}`;
            const livePkg = `l${i}`;
            for (const seed of EXTRACT_SHAPES.find((s) => s.name === unit.name)
               ?.seed?.[origin] ?? []) {
               await lake.origin(seed);
            }
            const result = {
               loadError: await lake.addPackage(pkg, unit.extract),
               liveLoadError: await lake.addPackage(livePkg, unit.live),
               buildProblems: [] as string[],
               rounds: [] as { live: Outcome; served: Outcome }[][],
            };
            results.set(unit.name, result);
            if (REPORT && (result.loadError || result.liveLoadError)) {
               reportRows.push(
                  `| ${origin} | ${unit.name} | (load) | ${(result.loadError ?? result.liveLoadError ?? "").replace(/\|/g, "\\|").replace(/\n/g, " ").slice(0, 600)} |`,
               );
            }
            if (result.loadError || result.liveLoadError) continue;
            const round = async () => {
               const run = await lake.build(pkg);
               if (run.status !== "MANIFEST_FILE_READY" || run.error) {
                  result.buildProblems.push(`run ${run.status}: ${run.error}`);
               }
               const failures = Object.entries(run.manifest?.failures ?? {});
               for (const [id, f] of failures) {
                  result.buildProblems.push(
                     `${id}: ${(f as { reason?: string }).reason}`,
                  );
               }
               const problem = unit.check?.(run);
               if (problem) result.buildProblems.push(problem);
               const outcomes: { live: Outcome; served: Outcome }[] = [];
               for (const c of unit.cases) {
                  outcomes.push({
                     live: await lake.run(livePkg, c.model, c.malloy, c.givens),
                     served: await lake.run(pkg, c.model, c.malloy, c.givens),
                  });
               }
               result.rounds.push(outcomes);
            };
            await round();
            for (const next of unit.rounds ?? []) {
               if (origin === "postgres")
                  await lake.origin(...(next.postgres ?? []));
               for (const [file, text] of Object.entries(
                  next.files?.(origin) ?? {},
               )) {
                  lake.writeFile(pkg, file, text);
                  lake.writeFile(livePkg, file, text);
               }
               await round();
            }
            if (REPORT) {
               for (const [r, outcomes] of result.rounds.entries()) {
                  for (const [j, c] of unit.cases.entries()) {
                     const o = outcomes[j];
                     reportRows.push(
                        `| ${origin} | ${unit.name} | ${c.name}${r ? ` (round ${r + 1})` : ""} | ${(failure(c, o.live, o.served) ?? `ok ${c.expect}`).replace(/\|/g, "\\|").replace(/\n/g, " ").slice(0, 400)} |`,
                     );
                  }
               }
               if (result.buildProblems.length) {
                  reportRows.push(
                     `| ${origin} | ${unit.name} | (build) | ${result.buildProblems.join("; ").replace(/\|/g, "\\|").replace(/\n/g, " ").slice(0, 600)} |`,
                  );
               }
            }
         }
      });

      afterAll(async () => {
         await lake?.close();
         await freshLoadPool();
      });

      it("opens the catalog and the origin", () => {
         expect(openError).toBeUndefined();
      });

      for (const name of skipped) {
         it.skip(`${name} [reads DuckDB SQL of its own: DuckDB origin only]`, () => {});
      }

      for (const unit of units) {
         describe(unit.name, () => {
            const loads = () => {
               const r = results.get(unit.name);
               expect(openError).toBeUndefined();
               expect(r?.liveLoadError).toBeUndefined();
               return r!;
            };
            const register = (title: string, test: () => void, gap?: Gap) => {
               if (gap && !RUN_GAPS) {
                  it.skip(
                     `${title} [gap ${gap.kind}${gap.issue ? ` ${gap.issue}` : ""}: ${gap.reason}]`,
                     test,
                  );
               } else {
                  it(title, test);
               }
            };
            if (unit.loadRefusal) {
               register(
                  `the load fails: ${unit.loadRefusal}`,
                  () => {
                     const r = loads();
                     expect(r.loadError ?? "").toContain(unit.loadRefusal!);
                  },
                  unit.gap,
               );
               // Where the load fails, each query is still checked live.
               return;
            }
            register(
               "loads and builds every extract",
               () => {
                  const r = loads();
                  expect(r.loadError).toBeUndefined();
                  expect(r.buildProblems).toEqual([]);
               },
               unit.gap,
            );
            const rounds = 1 + (unit.rounds?.length ?? 0);
            for (let round = 0; round < rounds; round++) {
               for (const [j, c] of unit.cases.entries()) {
                  const title = `${c.name}${round ? `, after round ${round + 1}` : ""}: ${c.expect === "refused" ? "refused" : "equal to live"}`;
                  register(
                     title,
                     () => {
                        const r = loads();
                        expect(r.loadError).toBeUndefined();
                        const o = r.rounds[round]?.[j];
                        expect(o).toBeDefined();
                        expect(failure(c, o.live, o.served)).toBeUndefined();
                        if (
                           c.expect !== "refused" &&
                           "answer" in o.live &&
                           "answer" in o.served
                        ) {
                           for (const t of tolerancesNeeded(
                              o.live.answer,
                              o.served.answer,
                           )) {
                              tolerated[t].push(
                                 `${origin} ${unit.name} ${c.name}`,
                              );
                           }
                        }
                     },
                     c.gap ?? unit.gap,
                  );
               }
            }
         });
      }
   });
}
