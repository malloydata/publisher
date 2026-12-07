// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The conformance fixture's `extract` variant: every shape that declares a
 * stored source or view (conformance/shapes.ts), rendered as a hand-written
 * `#(extract)` over a managed DuckLake catalog, and the extract variant's own
 * shapes (conformance/extract_shapes.ts), each built by a standalone run and
 * served through the real package path (extract_runner.ts). Each query's
 * answer from the extract must equal the origin's live answer (the same
 * shape with its declarations dropped, a package of its own), rows and result
 * metadata, under each column's declared comparison, and an extract must have
 * answered it; where the extract must not answer, it must refuse instead.
 *
 * What a shape expects when that does not hold is recorded with it
 * (conformance/extract_expectations.ts): a load refusal the extracts contract
 * requires, checked by its text, or a known bug, whose test asserts the wrong
 * output it gives today (`KnownBug.today`), so a fix, or a different wrong
 * output, turns it red. A metadata difference from live is allowed only where
 * a case names it (`tolerate`, field_difference.ts); none is by default.
 *
 * Each origin is a run of its own (ORIGINS): the package sandbox's DuckDB,
 * and a Postgres database loaded with the same rows (`postgresSeedSql`). A
 * corpus shape whose files read DuckDB SQL of their own runs on DuckDB only.
 * Each unit's extract plan and answers are a golden
 * (`tests/goldens/materialization/extract_conformance/`, regenerated with
 * UPDATE_GOLDENS=1).
 *
 * Opt-in: PUBLISHER_TEST_POSTGRES_URL, for the catalog (and the Postgres
 * origin). CONFORMANCE_GAPS=run runs nothing differently here (no gap is
 * declared); CONFORMANCE_REPORT=1 prints every case's outcome.
 */

import type { GivenValue } from "@malloydata/malloy";
import * as fs from "fs";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { strictRowDifference } from "../../../src/test_helpers/conformance/answer_difference";
import {
   type ExtractEnvironment,
   openExtractEnvironment,
   WAREHOUSE_ORIGIN,
} from "../../../src/test_helpers/conformance/extract_runner";
import {
   freshLoadPool,
   type Outcome,
} from "../../../src/test_helpers/conformance/package_runner";
import type { Materialization } from "../../../src/storage/DatabaseInterface";
import {
   expectGolden,
   removeGoldens,
   slug,
   unclaimedGoldens,
   UPDATING,
} from "../materialization_goldens/golden_files";
import {
   corpusDropSql,
   corpusRawModel,
   corpusSeedSql,
   DATA_FILES,
   POSTGRES_RAW_MODEL,
   postgresSeedSql,
} from "./conformance/data";
import {
   type ExtractOrigin,
   type KnownBug,
   refusalOn,
   todayOn,
} from "./conformance/extract_expectations";
import {
   EXTRACT_SHAPES,
   type ExtractQuery,
   type ExtractShape,
} from "./conformance/extract_shapes";
import {
   fieldDifference,
   type Tolerance,
   tolerancesNeeded,
} from "./conformance/field_difference";
import {
   hasExtractMarker,
   renderFiles,
   renderLiveFiles,
   SHAPES,
} from "./conformance/shapes";
import { rowDifference } from "./harness";

setDefaultTimeout(600_000);

const URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const REPORT = process.env.CONFORMANCE_REPORT === "1";
/** A real warehouse, run by hand (docs/extracts.md, Conformance). */
type Warehouse = "bigquery" | "snowflake" | "sqlserver";
/** An origin a run serves its extracts from. */
type RunOrigin = ExtractOrigin | Warehouse;

/**
 * The real-warehouse origin EXTRACT_CONFORMANCE_* configures, if any: which
 * warehouse, its Publisher connection (JSON, or a path to a JSON file), and
 * the schema or dataset its corpus tables are created in, which a run
 * creates only with EXTRACT_CONFORMANCE_CREATE_TABLES=1 and drops after.
 */
const WAREHOUSE = (():
   | {
        kind: Warehouse;
        connection: Record<string, unknown>;
        prefix: string;
     }
   | undefined => {
   const kind = process.env.EXTRACT_CONFORMANCE_WAREHOUSE as Warehouse;
   const connection = process.env.EXTRACT_CONFORMANCE_CONNECTION;
   const schema = process.env.EXTRACT_CONFORMANCE_SCHEMA;
   if (!kind || !connection || !schema) return undefined;
   if (!["bigquery", "snowflake", "sqlserver"].includes(kind)) {
      throw new Error(
         `EXTRACT_CONFORMANCE_WAREHOUSE=${kind} is not a warehouse the run reads`,
      );
   }
   if (process.env.EXTRACT_CONFORMANCE_CREATE_TABLES !== "1") {
      throw new Error(
         "EXTRACT_CONFORMANCE_CREATE_TABLES=1 is required: the run creates its corpus tables in EXTRACT_CONFORMANCE_SCHEMA, and drops them after",
      );
   }
   return {
      kind,
      connection: JSON.parse(
         connection.trim().startsWith("{")
            ? connection
            : fs.readFileSync(connection, "utf8"),
      ),
      prefix: `${schema}.xconf_${Date.now().toString(36)}_`,
   };
})();

const ORIGINS: RunOrigin[] = [
   "duckdb",
   "postgres",
   ...(WAREHOUSE ? [WAREHOUSE.kind] : []),
];
/** The golden area this spec owns. */
const EXTRACT_GOLDEN_AREA = "extract_conformance";

/** A query the variant runs: in which model, what it must do. */
interface Case {
   name: string;
   model: string;
   malloy: string;
   givens?: Record<string, GivenValue>;
   expect: NonNullable<ExtractQuery["expect"]>;
   refusal?: string;
   bug?: KnownBug;
   /** Metadata differences it may have from live's, each named. */
   tolerate?: Tolerance[];
}

/** One package pair the variant serves: the extract and its live origin. */
interface Unit {
   name: string;
   extract: Record<string, string>;
   live: Record<string, string>;
   cases: Case[];
   seed?: string[];
   /**
    * The extract package's load fails, its error holding this text; `true`,
    * with any error (a real warehouse, whose refusal may be its own).
    */
   loadRefusal?: string | true;
   /** Why, when the refusal is a corpus shape's. */
   reason?: string;
   /** Every build fails each extract with this text. */
   buildFailure?: string;
   /** A known bug keeps it from loading. */
   bug?: KnownBug;
   rounds?: ExtractShape["rounds"];
   check?: ExtractShape["check"];
}

interface UnitResult {
   loadError?: string;
   liveLoadError?: string;
   /** What each build failed, or the run's error. */
   buildProblems: string[];
   /** Each round's outcomes, by case. */
   rounds: { live: Outcome; served: Outcome }[][];
   golden?: string;
}

/** The units one origin serves: the corpus's shapes, then the extract shapes. */
function unitsFor(origin: RunOrigin): {
   units: Unit[];
   skipped: string[];
} {
   const units: Unit[] = [];
   const skipped: string[] = [];
   const raw =
      origin === "postgres"
         ? POSTGRES_RAW_MODEL
         : origin === "duckdb"
           ? undefined
           : corpusRawModel(origin, WAREHOUSE_ORIGIN, WAREHOUSE!.prefix);
   for (const shape of SHAPES) {
      if (!hasExtractMarker(shape)) continue;
      if (
         origin !== "duckdb" &&
         Object.values(shape.files).some((t) => t.includes("duckdb."))
      ) {
         skipped.push(shape.name);
         continue;
      }
      units.push({
         name: shape.name,
         extract: { ...DATA_FILES, ...renderFiles(shape, "extract", raw) },
         live: { ...DATA_FILES, ...renderLiveFiles(shape, raw) },
         cases: shape.queries.map((q) => ({
            name: q.name,
            model: q.model ?? Object.keys(shape.files)[0],
            malloy: q.malloy,
            ...(q.givens
               ? { givens: q.givens as Record<string, GivenValue> }
               : {}),
            expect: "extract",
            ...(q.extractBug ? { bug: q.extractBug } : {}),
            ...(q.extractTolerate ? { tolerate: q.extractTolerate } : {}),
         })),
         loadRefusal:
            origin === "duckdb" || origin === "postgres"
               ? refusalOn(shape.extract, origin)
               : refusalOn(shape.extract, "duckdb") ||
                   refusalOn(shape.extract, "postgres")
                 ? true
                 : undefined,
         reason: shape.extract?.reason,
         bug: shape.extract?.bug,
      });
   }
   for (const shape of EXTRACT_SHAPES) {
      if (origin !== "duckdb" && origin !== "postgres") continue;
      if (!shape.origins.includes(origin)) continue;
      const files = shape.packages(origin);
      units.push({
         name: shape.name,
         extract: files.extract,
         live: files.live,
         cases: shape.queries
            .filter((q) => !q.origins || q.origins.includes(origin))
            .map((q) => ({
               name: q.name,
               model: q.model ?? "m.malloy",
               malloy: q.malloy,
               ...(q.givens ? { givens: q.givens } : {}),
               expect: q.expect ?? "extract",
               ...(q.refusal ? { refusal: q.refusal } : {}),
               ...(q.bug ? { bug: q.bug } : {}),
               ...(q.tolerate ? { tolerate: q.tolerate } : {}),
            })),
         ...(origin === "postgres" && shape.seed ? { seed: shape.seed } : {}),
         loadRefusal:
            typeof shape.loadRefusal === "string"
               ? shape.loadRefusal
               : shape.loadRefusal?.[origin],
         buildFailure: shape.buildFailure,
         bug: shape.bug,
         rounds: shape.rounds,
         check: shape.check,
      });
   }
   return { units, skipped };
}

/** Why `served` fails `c` against `live`, or undefined when it passes. */
function failure(c: Case, live: Outcome, served: Outcome): string | undefined {
   if (c.expect === "denied") {
      if (!("error" in live)) return "live answered a caller it must deny";
      if (!("error" in served)) return "the extract answered a denied caller";
      return undefined;
   }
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
   const fields = fieldDifference(live.answer, served.answer, c.tolerate ?? []);
   if (fields) return `fields: ${fields}`;
   const by = `${served.answer.servedBy} from ${served.answer.servedFrom}`;
   if (c.expect === "live") {
      return served.answer.servedBy === "live"
         ? undefined
         : `answered by ${by}, not live`;
   }
   return served.answer.servedBy === "extract" &&
      served.answer.servedFrom === "extract"
      ? undefined
      : `answered by ${by}, not an extract`;
}

/** A row value as a golden holds it: a bigint as its digits, a date as ISO. */
function goldenValue(_key: string, value: unknown): unknown {
   if (typeof value === "bigint") return `${value}n`;
   return value;
}

/**
 * A unit's golden: each extract the load planned (its target, form, origin,
 * columns and upstreams), then each round's served outcome per case: its
 * rows, sorted, or its refusal's reason.
 */
async function goldenOf(
   lake: ExtractEnvironment,
   pkg: string,
   unit: Unit,
   result: UnitResult,
): Promise<string> {
   const plan = result.loadError
      ? { loadError: result.loadError.split("\n").slice(0, 4) }
      : {
           extracts: [...(await lake.extractPlan(pkg))]
              .sort((a, b) => a.target.localeCompare(b.target))
              .map((e) => ({
                 target: e.target,
                 targetKind: e.targetKind ?? "query",
                 queryName: e.queryName,
                 modelPath: e.modelPath,
                 origin: `${e.originConnection} (${e.originDialect})`,
                 columns: e.columns,
                 upstreams: e.upstreams,
              })),
        };
   const rounds = result.rounds.map((outcomes) =>
      outcomes.map((o, j) => ({
         query: unit.cases[j].name,
         ...("error" in o.served
            ? {
                 refused:
                    /\b(EXTRACT_[A-Z_]+)\b/.exec(o.served.error)?.[1] ??
                    o.served.error.split("\n")[0].slice(0, 160),
              }
            : {
                 servedBy: o.served.answer.servedBy,
                 // Sorted: rows that tie on a query's ordering come back in
                 // either order, which its comparison with live allows.
                 rows: [...o.served.answer.rows].sort((a, b) =>
                    JSON.stringify(a, goldenValue).localeCompare(
                       JSON.stringify(b, goldenValue),
                    ),
                 ),
              }),
      })),
   );
   return `${JSON.stringify(
      {
         ...plan,
         ...(result.buildProblems.length
            ? { buildProblems: result.buildProblems.length }
            : {}),
         rounds,
      },
      goldenValue,
      2,
   )}\n`;
}

const reportRows: string[] = [];
const claimed = new Set<string>();
let ranEvery = true;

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
      let lake: ExtractEnvironment | undefined;
      let openError: string | undefined;
      const results = new Map<string, UnitResult>();
      const cell = (text: string) =>
         text
            .replace(/\\/g, "\\\\")
            .replace(/\|/g, "\\|")
            .replace(/\n/g, " ")
            .slice(0, 2000);

      beforeAll(async () => {
         await freshLoadPool();
         try {
            lake = await openExtractEnvironment({
               postgresUrl: URL!,
               postgresOrigin: origin === "postgres",
               ...(WAREHOUSE && origin === WAREHOUSE.kind
                  ? { warehouseOrigin: WAREHOUSE.connection }
                  : {}),
            });
            if (origin === "postgres") await lake.origin(...postgresSeedSql());
            if (WAREHOUSE && origin === WAREHOUSE.kind) {
               await lake.origin(...corpusSeedSql(origin, WAREHOUSE.prefix));
            }
         } catch (error) {
            openError = error instanceof Error ? error.message : String(error);
            return;
         }
         for (const [i, unit] of units.entries()) {
            const pkg = `x${i}`;
            const livePkg = `l${i}`;
            await lake.origin(...(unit.seed ?? []));
            const result: UnitResult = {
               loadError: await lake.addPackage(pkg, unit.extract),
               liveLoadError: await lake.addPackage(livePkg, unit.live),
               buildProblems: [],
               rounds: [],
            };
            results.set(unit.name, result);
            if (!result.loadError && !result.liveLoadError) {
               const rounds = [undefined, ...(unit.rounds ?? [])];
               for (const [r, change] of rounds.entries()) {
                  if (change && origin === "postgres") {
                     await lake.origin(...(change.postgres ?? []));
                  }
                  if (change && origin === "duckdb") {
                     for (const [file, text] of Object.entries(
                        change.files ?? {},
                     )) {
                        lake.writeFile(pkg, file, text);
                        lake.writeFile(livePkg, file, text);
                     }
                  }
                  const run: Materialization = await lake.build(pkg);
                  result.buildProblems.push(...problemsOf(run));
                  const checked = unit.check?.(run, r);
                  if (checked) result.buildProblems.push(checked);
                  const outcomes: UnitResult["rounds"][number] = [];
                  for (const c of unit.cases) {
                     outcomes.push({
                        live: await lake.run(
                           livePkg,
                           c.model,
                           c.malloy,
                           c.givens,
                        ),
                        served: await lake.run(
                           pkg,
                           c.model,
                           c.malloy,
                           c.givens,
                        ),
                     });
                  }
                  result.rounds.push(outcomes);
               }
            }
            if (!result.liveLoadError) {
               result.golden = await goldenOf(lake, pkg, unit, result);
            }
            if (REPORT) {
               const row = (query: string, outcome: string) =>
                  reportRows.push(
                     `| ${origin} | ${unit.name} | ${query} | ${cell(outcome)} |`,
                  );
               if (result.loadError || result.liveLoadError) {
                  row("(load)", result.loadError ?? result.liveLoadError ?? "");
               }
               if (result.buildProblems.length) {
                  row("(build)", result.buildProblems.join("; "));
               }
               for (const [r, outcomes] of result.rounds.entries()) {
                  for (const [j, c] of unit.cases.entries()) {
                     const o = outcomes[j];
                     row(
                        `${c.name}${r ? ` (round ${r + 1})` : ""}`,
                        failure(c, o.live, o.served) ??
                           `ok ${c.expect}${
                              "answer" in o.live && "answer" in o.served
                                 ? ` [needs: ${tolerancesNeeded(o.live.answer, o.served.answer).join(",")}]`
                                 : ""
                           }`,
                     );
                  }
               }
            }
         }
      });

      afterAll(async () => {
         if (WAREHOUSE && origin === WAREHOUSE.kind) {
            await lake
               ?.origin(...corpusDropSql(WAREHOUSE.prefix))
               .catch(() => undefined);
         }
         await lake?.close();
         await freshLoadPool();
      });

      /** What a settled run failed: its error, or a failed extract. */
      function problemsOf(run: Materialization): string[] {
         const problems: string[] = [];
         if (run.status !== "MANIFEST_FILE_READY" || run.error) {
            problems.push(`run ${run.status}: ${run.error}`);
         }
         for (const [id, f] of Object.entries(run.manifest?.failures ?? {})) {
            const { code, reason } = f as { code?: string; reason?: string };
            problems.push(`${id}: ${code ? `[${code}] ` : ""}${reason}`);
         }
         return problems;
      }

      it("opens the catalog and the origin", () => {
         expect(openError).toBeUndefined();
      });

      for (const name of skipped) {
         it.skip(`${name} [reads DuckDB SQL of its own: DuckDB origin only]`, () => {});
      }

      for (const unit of units) {
         describe(unit.name, () => {
            const loaded = () => {
               expect(openError).toBeUndefined();
               const r = results.get(unit.name);
               expect(r?.liveLoadError).toBeUndefined();
               return r!;
            };
            /** What a known bug answers today on this origin, if recorded. */
            const todayOf = (bug: KnownBug | undefined) =>
               bug && (origin === "duckdb" || origin === "postgres")
                  ? todayOn(bug, origin)
                  : undefined;
            /**
             * `test`, which asserts `expected` of what it checks. Under a known
             * bug, `expected` is today's wrong output when recorded, so a fix
             * or a different wrong output turns it red; without one it runs
             * as `test.failing`.
             */
            const check = (
               title: string,
               test: (expected: string | undefined) => void,
               bug?: KnownBug,
            ) => {
               const today = todayOf(bug);
               if (!bug) it(title, () => test(undefined));
               else if (today !== undefined) {
                  it(`${title} [${bug.bug}; asserts today's output]`, () =>
                     test(today));
               } else
                  it.failing(`${title} [${bug.bug}]`, () => test(undefined));
            };
            const titleOf = (c: Case, round: number) => {
               const verdict =
                  c.expect === "refused" || c.expect === "denied"
                     ? c.expect
                     : c.expect === "live"
                       ? "live, equal to live"
                       : "equal to live";
               return `${c.name}${round ? `, after round ${round + 1}` : ""}: ${verdict}`;
            };
            const rounds = 1 + (unit.rounds?.length ?? 0);

            if (unit.loadRefusal) {
               const text = unit.loadRefusal === true ? "" : unit.loadRefusal;
               it(`the load is refused${text ? `: ${text}` : ""}${unit.reason ? ` [${unit.reason}]` : ""}`, () => {
                  const { loadError } = loaded();
                  expect(loadError).toBeDefined();
                  expect(loadError).toContain(text);
               });
               return;
            }
            const loadBug = todayOf(unit.bug);
            if (unit.bug && loadBug !== undefined) {
               // A bug keeps it from loading: today's load error is asserted,
               // and its queries wait for the fix.
               it(`the load fails today: ${loadBug} [${unit.bug.bug}]`, () => {
                  expect(loaded().loadError ?? "").toContain(loadBug);
               });
               for (const c of unit.cases) {
                  it.skip(`${titleOf(c, 0)} [${unit.bug.bug}: it does not load]`, () => {});
               }
            } else {
               if (unit.buildFailure) {
                  check(
                     `every build fails: ${unit.buildFailure}`,
                     () => {
                        const r = loaded();
                        expect(r.loadError).toBeUndefined();
                        // A run whose every extract failed fails as a run:
                        // each extract's failure names the code.
                        expect(
                           r.buildProblems.filter(
                              (p) =>
                                 !p.startsWith("run ") &&
                                 !p.includes(`[${unit.buildFailure}]`),
                           ),
                        ).toEqual([]);
                        expect(
                           r.buildProblems.some((p) =>
                              p.includes(`[${unit.buildFailure}]`),
                           ),
                        ).toBe(true);
                     },
                     unit.bug,
                  );
               } else {
                  check(
                     "loads and builds every extract",
                     () => {
                        const r = loaded();
                        expect(r.loadError).toBeUndefined();
                        expect(r.buildProblems).toEqual([]);
                     },
                     unit.bug,
                  );
               }
               for (let round = 0; round < rounds; round++) {
                  for (const [j, c] of unit.cases.entries()) {
                     check(
                        titleOf(c, round),
                        (expected) => {
                           const r = loaded();
                           expect(r.loadError).toBeUndefined();
                           const o = r.rounds[round]?.[j];
                           expect(o).toBeDefined();
                           expect(failure(c, o.live, o.served)).toBe(expected);
                        },
                        c.bug ?? unit.bug,
                     );
                  }
               }
            }
            if (origin !== "duckdb" && origin !== "postgres") return;
            it("matches its golden", () => {
               const r = loaded();
               const file = `${EXTRACT_GOLDEN_AREA}/${slug(unit.name)}.${origin}.json`;
               claimed.add(file);
               expectGolden(file, r.golden);
            });
         });
      }

      afterAll(() => {
         if (openError) ranEvery = false;
      });
   });
}

describe.skipIf(!URL)("extract conformance: goldens", () => {
   it("leaves no golden that no unit produces", () => {
      if (!ranEvery) return;
      const stale = unclaimedGoldens(EXTRACT_GOLDEN_AREA, claimed);
      if (UPDATING) {
         removeGoldens(stale);
         return;
      }
      expect(stale).toEqual([]);
   });
});
