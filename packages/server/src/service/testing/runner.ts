// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The test runner: `publisher --check --check-tests` (testing design, open
 * question 7: the runner lives in the server, so the skip rule, the note
 * checks and the query path are the load's own).
 *
 * A fixture run (the default) is hermetic: no credentials, no warehouse.
 *
 *  1. Discover. Each package's models, test files included, are compiled
 *     against its fixture tables, and every `#(test)` note is read.
 *  2. Group. Tests that need the same data and clock share an environment:
 *     a fixture set, a test's own `fixture_rows=`, its `now=` and
 *     `timezone=`. Each group's databases are built once, read-only, so
 *     every test sees its set as written and nothing another test did.
 *  3. Load. One temporary server root holds an environment per group, each
 *     with the config's connections replaced by DuckDB connections of the
 *     same name over that group's databases (INTERIM: a connection swap,
 *     until fixtures bind per `conn.table()` handle; fixtures.ts). A source
 *     the group's fixtures do not cover is left out of its load, and its
 *     tests are a `fixture-set-incomplete` setup error. The load is check mode's: its
 *     findings are reported as `--check` reports them.
 *  4. Run. Tests run in a shuffled order whose seed is printed, through
 *     Publisher's own query path: the gates, the givens and the access
 *     record apply as they do to any caller (D6).
 *
 * A data run (`--check-tests-on data`) skips 2 and loads the config as
 * written, with its real connections, and runs the `on="data"` tests.
 */

import { Runtime, type GivenValue, type ModelDef } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import crypto from "crypto";
import fs from "fs";
import os from "os";
import path from "path";
import { fileURLToPath, pathToFileURL } from "url";
import { PUBLISHER_DATA_DIR } from "../../constants";
import { internalErrorToHttpError } from "../../errors";
import { outcomeOf } from "../access_record";
import type { EnvironmentStore } from "../environment_store";
import {
   parseEnvironmentName,
   parsePackageName,
   VersionRef,
} from "../identity";
import { QuerySlots } from "../../query_concurrency";
import { QueryUseCase, REST_QUERY_OPTIONS } from "../../usecases/query";
import { modelTestInventory, type ModelTestInventory } from "./model_tests";
import { criteriaOf } from "./criteria";
import {
   CHANGED,
   contentAddress,
   inShard,
   LAST_FAILED,
   selectsByState,
   stateKey,
   type TestState,
} from "./selection";
import type { Row } from "./compare";
import {
   executeTest,
   type QueryAnswer,
   type QueryPort,
   type QueryRequest,
   type TestContext,
} from "./execute";
import {
   coverageOf,
   readStatements,
   uncoveredIn,
   type Coverage,
   type PackageStatements,
} from "./fixture_coverage";
import {
   buildFixtureDatabases,
   DEFAULT_FIXTURE_SET,
   FIXTURES_DIRECTORY,
   readFixtureSets,
   type FixtureProblem,
   type FixtureSet,
} from "./fixtures";
import type { RunProblem, RunSummary, TestResult } from "./results";
import {
   isTestPath,
   isUnderTestsDirectory,
   TEST_FILE_SUFFIX,
} from "./test_files";
import { annotationNearMisses, authoredNotes } from "../annotation_near_miss";
import {
   localLockedDuckDBOptions,
   sandboxedDuckDBOptions,
} from "../duckdb_lockdown";
import { modelDefOf } from "../governance/ir/compiled_model";

import type { TestDeclaration, TestScalar } from "./test_note";
import { publisherRouteOf } from "../annotation_reader";
import {
   confinedPackagePath,
   readPackageURL,
   readPackageURLSync,
} from "../../utils";
import { expandedConfig } from "../../config";

export interface TestRunOptions {
   on: "fixtures" | "data";
   select: readonly string[];
   seed: number;
   update: boolean;
   /** Running under CI (`CI` set): `--update` is refused, a `.new` file fails. */
   ci: boolean;
   cwd: string;
   /**
    * The server's own query use case, for a run inside a serving server, so
    * a test takes a query slot like any other query. Absent (check mode): a
    * use case of the run's own.
    */
   useCase?: QueryUseCase;
   /**
    * Who the run's queries are recorded as (the access record): the run's
    * id, and the caller who started it, when one is known.
    */
   identity?: { caller?: string; testRunId?: string };
   /** The last run's addresses and outcomes, for `changed` and `last-failed`. */
   state?: TestState;
   /** Run one slice of the selected tests (`--check-tests-shard i/n`). */
   shard?: { index: number; count: number };
}

/** A package the config names, as the runner reads it. */
interface PackagePlan {
   environment: string;
   name: string;
   dir: string;
   connections: string[];
   /**
    * The environment's connection settings as the config writes them, for
    * a data run's content address: the same name pointed at another
    * database is another run. Absent on a server run.
    */
   connectionSettings?: string;
   manifest: TestsManifest;
   sets: Map<string, FixtureSet>;
   models: DiscoveredModel[];
   /**
    * Its model files' statements, read for fixture coverage before any
    * compile (fixture_coverage.ts; interim, while fixtures swap connections).
    */
   statements?: PackageStatements;
   /** The version a data run reads; absent: `latest`. */
   versionId?: string;
   /**
    * Who started the run: MCP accepts no bypass (D6), so a system test is
    * not run there.
    */
   surface?: "cli" | "rest" | "mcp";
   /**
    * Whether a system test's query skips `#(authorize)` (D6). The CLI's own
    * run does; a server run does only when its request presented the
    * data-management bypass, as any query must. Absent: it does.
    */
   bypass?: boolean;
   /**
    * Givens the run's request supplies, over `publisher.json`'s, for the
    * tests that run as the caller; a system test never reads them (D6).
    */
   requestGivens?: Record<string, GivenValue>;
   /** Each picked test's content address, by name (T6). */
   addresses: Map<string, string>;
   /** Tests that run, each with its group key. */
   planned: { test: TestDeclaration; model: DiscoveredModel; group: string }[];
   results: TestResult[];
}

interface DiscoveredModel {
   path: string;
   inTestFile: boolean;
   tests: TestDeclaration[];
   ordered: (queryName: string) => boolean;
   affects: (subject: string) => string[];
   secureGivens: Set<string>;
   querySource: (queryName: string) => string | undefined;
   /** The sources and named queries the model exports (coverage, T4). */
   exported: { sources: string[]; queries: string[] };
}

/** `publisher.json`'s `tests` block: defaults a deployment sets without editing the model. */
interface TestsManifest {
   fixtures?: string;
   /** `false`: no generated join-integrity tests (T5). */
   joins?: boolean;
   givens: Record<string, TestScalar>;
   overrides: Record<
      string,
      { severity?: "error" | "warn"; max_failures?: number }
   >;
}

/** One environment the run loads: a package, in one group's data and clock. */
interface GroupEnvironment {
   name: string;
   plan: PackagePlan;
   key: string;
   set?: FixtureSet;
   inline: TestDeclaration["setup"]["fixtureRows"];
   now?: string;
   timezone?: string;
   base: boolean;
   /**
    * The sources and named queries this group's fixtures do not cover,
    * each with the handles it lacks: blanked from the group's load, and
    * their tests not run (`fixture_set_incomplete`).
    */
   uncovered?: Coverage;
}

/**
 * The problems of one model file a test run reports and its load does not:
 * a test file's `#(test)` findings (a malformed note, a near miss, a note on
 * an output field), which the load leaves to the run so a broken test never
 * fails it, and an import from a serving model of a test file, which a
 * serving load refuses and a test run, which loads test files, would not.
 */
function modelFileProblems(
   plan: Pick<PackagePlan, "environment" | "name" | "dir">,
   rel: string,
   modelDef: ModelDef,
): RunProblem[] {
   const where = {
      environment: plan.environment,
      package: plan.name,
      file: displayPath(plan, rel),
   };
   if (isTestPath(rel)) {
      return annotationNearMisses(authoredNotes(modelDef), { testFiles: true })
         .filter((f) => f.route === "test")
         .map((f) => ({
            severity: "error" as const,
            code: f.code,
            message: `${f.message}${f.rewrite ? `; ${f.rewrite}` : ""}`,
            ...where,
            ...(f.at
               ? {
                    line: f.at.range.start.line + 1,
                    column: f.at.range.start.character + 1,
                 }
               : {}),
         }));
   }
   const out: RunProblem[] = [];
   for (const imported of modelDef.imports ?? []) {
      let target: string;
      try {
         target = path
            .relative(plan.dir, fileURLToPath(imported.importURL))
            .split(path.sep)
            .join("/");
      } catch {
         continue;
      }
      if (target.startsWith("../") || !isTestPath(target)) continue;
      out.push({
         severity: "error",
         code: "test-import-invalid",
         message: `${rel} imports ${target}, a test file, which a serving load refuses: move what they share into a serving model`,
         ...where,
         line: imported.location.range.start.line + 1,
         column: imported.location.range.start.character + 1,
      });
   }
   return out;
}

/**
 * A load error's key in the map a run reads (runPlanned's `loadErrors`):
 * an environment and a package, or the environment alone when the whole
 * environment failed.
 */
export function loadErrorKey(environment: string, pkg?: string): string {
   return JSON.stringify([environment, pkg ?? null]);
}

/** A seeded shuffle (mulberry32), so `--check-tests-seed` replays an order. */
export function shuffle<T>(items: readonly T[], seed: number): T[] {
   let a = seed >>> 0;
   const next = () => {
      a = (a + 0x6d2b79f5) >>> 0;
      let t = a;
      t = Math.imul(t ^ (t >>> 15), t | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
   };
   const out = [...items];
   for (let i = out.length - 1; i > 0; i--) {
      const j = Math.floor(next() * (i + 1));
      [out[i], out[j]] = [out[j], out[i]];
   }
   return out;
}

/**
 * Whether a test matches a `--check-tests-select` entry. `source:orders`
 * picks the source's own tests, its fields' tests, and the tests of every
 * named query over it (`querySource` names a query's source).
 */
export function selects(
   entry: string,
   test: TestDeclaration,
   model: string,
   querySource: (queryName: string) => string | undefined = () => undefined,
): boolean {
   if (entry.startsWith("tag:")) return test.tags.includes(entry.slice(4));
   if (entry.startsWith("path:")) return globMatches(entry.slice(5), model);
   if (entry.startsWith("source:")) {
      const s = entry.slice(7);
      if (test.placement === "query") return querySource(test.subject) === s;
      return test.subject === s || test.subject.startsWith(`${s}.`);
   }
   return globMatches(entry, test.name);
}

/**
 * Whether `text` matches `pattern`, where `*` is any run of characters and
 * `?` any one. It backtracks only to the last `*`, so a selector a request
 * sends costs at most its length times the name's, however many `*` it has.
 */
export function globMatches(pattern: string, text: string): boolean {
   let p = 0;
   let t = 0;
   let star = -1;
   let mark = 0;
   while (t < text.length) {
      // A `*` is a wildcard before it is a character: `a*` matches `a*b`.
      if (p < pattern.length && pattern[p] === "*") {
         star = p++;
         mark = t;
      } else if (
         p < pattern.length &&
         (pattern[p] === "?" || pattern[p] === text[t])
      ) {
         p++;
         t++;
      } else if (star >= 0) {
         p = star + 1;
         t = ++mark;
      } else {
         return false;
      }
   }
   while (p < pattern.length && pattern[p] === "*") p++;
   return p === pattern.length;
}

function readManifest(
   dir: string,
   problems: RunProblem[],
   where: Pick<RunProblem, "environment" | "package">,
): TestsManifest {
   const manifest: TestsManifest = { givens: {}, overrides: {} };
   const file = path.join(dir, "publisher.json");
   let raw: unknown;
   try {
      raw = JSON.parse(fs.readFileSync(file, "utf8"));
   } catch {
      return manifest;
   }
   const tests = (raw as { tests?: unknown })?.tests;
   if (tests === undefined) return manifest;
   if (typeof tests !== "object" || tests === null) {
      problems.push({
         severity: "error",
         code: "test-config-invalid",
         message:
            "publisher.json `tests` holds { fixtures, givens, overrides, joins }",
         ...where,
      });
      return manifest;
   }
   const t = tests as Record<string, unknown>;
   for (const key of Object.keys(t)) {
      if (!["fixtures", "givens", "overrides", "joins"].includes(key)) {
         problems.push({
            severity: "error",
            code: "test-config-invalid",
            message: `publisher.json tests.${key} is not read (it reads fixtures, givens, overrides and joins)`,
            ...where,
         });
      }
   }
   if (typeof t.fixtures === "string") manifest.fixtures = t.fixtures;
   if (t.joins !== undefined) {
      if (typeof t.joins !== "boolean") {
         problems.push({
            severity: "error",
            code: "test-config-invalid",
            message:
               "publisher.json tests.joins is true or false: whether each join_one gets a generated join-integrity test",
            ...where,
         });
      } else manifest.joins = t.joins;
   }
   if (t.givens && typeof t.givens === "object") {
      manifest.givens = t.givens as Record<string, TestScalar>;
   }
   if (t.overrides && typeof t.overrides === "object") {
      for (const [name, o] of Object.entries(
         t.overrides as Record<string, Record<string, unknown>>,
      )) {
         const severity = o?.severity;
         const max = o?.max_failures;
         if (
            severity !== undefined &&
            severity !== "error" &&
            severity !== "warn"
         ) {
            problems.push({
               severity: "error",
               code: "test-config-invalid",
               message: `tests.overrides["${name}"].severity is "error" or "warn"`,
               ...where,
            });
            continue;
         }
         if (
            max !== undefined &&
            (typeof max !== "number" || !Number.isInteger(max) || max < 0)
         ) {
            problems.push({
               severity: "error",
               code: "test-config-invalid",
               message: `tests.overrides["${name}"].max_failures is a whole number`,
               ...where,
            });
            continue;
         }
         manifest.overrides[name] = {
            ...(severity ? { severity: severity as "error" | "warn" } : {}),
            ...(max !== undefined ? { max_failures: max as number } : {}),
         };
      }
   }
   return manifest;
}

/** Every model file a test run compiles, package-relative. */
function modelFiles(dir: string): string[] {
   const out: string[] = [];
   const walk = (rel: string) => {
      for (const entry of fs.readdirSync(path.join(dir, rel), {
         withFileTypes: true,
      })) {
         if (entry.name.startsWith(".") || entry.name === "node_modules")
            continue;
         const next = rel ? `${rel}/${entry.name}` : entry.name;
         if (entry.isDirectory()) {
            if (next === "tests/fixtures" || next === "tests/expected")
               continue;
            walk(next);
         } else if (entry.name.endsWith(".malloy")) out.push(next);
      }
   };
   walk("");
   return out.sort();
}

/**
 * Each `#(test)` note written above `primary_key:`, which Malloy drops
 * without a word (testing design, open question 14): a key test there would
 * silently check nothing.
 */
export function primaryKeyNoteProblems(
   text: string,
): { line: number; column: number }[] {
   const lines = text.split(/\r?\n/);
   const out: { line: number; column: number }[] = [];
   for (let i = 0; i < lines.length; i++) {
      if (!/^\s*primary_key\s*:/.test(lines[i])) continue;
      // Every note in the group right above it: Malloy drops them all.
      const group: { line: number; column: number }[] = [];
      let j = i - 1;
      while (j >= 0) {
         const prev = lines[j].trim();
         if (prev === "" || prev.startsWith("//") || prev.startsWith("--")) {
            j--;
            continue;
         }
         // A line note, or the opening of a block note that ends here. Its
         // route is the registry's to read.
         const opens =
            prev === "|#"
               ? lines
                    .slice(0, j)
                    .findLastIndex((l) => l.trimStart().startsWith("#|"))
               : prev.startsWith("#")
                 ? j
                 : -1;
         if (opens < 0) break;
         const note = lines
            .slice(opens, j + 1)
            .join("\n")
            .trimStart();
         if (publisherRouteOf(note) === "test") {
            group.push({
               line: opens + 1,
               column: lines[opens].indexOf("#") + 1,
            });
         }
         j = opens - 1;
      }
      out.push(...group.reverse());
   }
   return out;
}

/**
 * What a run reads of one model, from its test inventory (model_tests.ts):
 * the package load worker's on a server, read here for a fixture compile.
 */
function discovered(
   modelPath: string,
   inventory: ModelTestInventory,
): DiscoveredModel {
   // A model file's own joins get their generated tests; a test file's
   // sources are the tests' own.
   const inTestFile = isTestPath(modelPath);
   const ordered = new Set(inventory.ordered);
   const affects = new Map(inventory.affects);
   const querySources = new Map(inventory.querySources);
   return {
      path: modelPath,
      inTestFile,
      tests: inTestFile
         ? inventory.written
         : [...inventory.written, ...inventory.joins],
      ordered: (name) => ordered.has(name),
      affects: (subject) => affects.get(subject) ?? [],
      secureGivens: new Set(inventory.secureGivens),
      querySource: (name) => querySources.get(name),
      exported: inventory.exported,
   };
}

/**
 * Compile each model of a package against `connections` to read its tests.
 * A file that does not compile declares nothing here; the load reports why.
 */
async function discoverOnFixtures(
   plan: PackagePlan,
   setupSQL: Map<string, string>,
   problems: RunProblem[],
   /** Files as discovery reads them, a source no set covers blanked. */
   reduced: Map<string, string> = new Map(),
   /** Where the fixture databases the setup attaches are. */
   fixtureDir: string = plan.dir,
): Promise<void> {
   const relOf = (file: string) =>
      path.relative(plan.dir, file).split(path.sep).join("/");
   const opened = new Map<string, DuckDBConnection>();
   const lookupConnection = async (name?: string) => {
      const key = name ?? "duckdb";
      let conn = opened.get(key);
      if (!conn) {
         // Under the server's lockdown (duckdb_lockdown.ts): the package's
         // sandbox confined to the package, a fixture connection to the
         // databases its setup attaches.
         conn =
            key === "duckdb"
               ? new DuckDBConnection({
                    name: "duckdb",
                    ...sandboxedDuckDBOptions(plan.dir),
                 })
               : new DuckDBConnection({
                    name: key,
                    setupSQL: setupSQL.get(key) ?? "",
                    ...localLockedDuckDBOptions(fixtureDir),
                 });
         opened.set(key, conn);
      }
      return conn;
   };
   const runtime = new Runtime({
      urlReader: {
         // The package's confined reader, as a load's: a model or an
         // import that resolves outside the package is refused, and a
         // reduced text stands in only for a file of the package.
         readURL: async (url: URL) => {
            const file = await confinedPackagePath(plan.dir, url);
            return (
               reduced.get(relOf(fileURLToPath(url))) ??
               fs.promises.readFile(file, "utf8")
            );
         },
      },
      connections: { lookupConnection },
   });
   try {
      for (const rel of modelFiles(plan.dir)) {
         const url = pathToFileURL(path.join(plan.dir, rel));
         let text: string;
         try {
            text = await readPackageURL(plan.dir, url);
         } catch (error) {
            problems.push({
               severity: "error",
               code: "test-not-run",
               message: `${rel} was not read, so its tests did not run: ${firstLine(error instanceof Error ? error.message : String(error))}`,
               environment: plan.environment,
               package: plan.name,
               file: displayPath(plan, rel),
            });
            continue;
         }
         for (const at of primaryKeyNoteProblems(text)) {
            problems.push({
               severity: "error",
               code: "test-invalid",
               message:
                  'a #(test) note above primary_key: is dropped by Malloy, so it checks nothing; write unique=["<key>"] on the source, or unique on the key\'s dimension',
               environment: plan.environment,
               package: plan.name,
               file: displayPath(plan, rel),
               ...at,
            });
         }
         try {
            const model = await runtime.loadModel(url).getModel();
            const modelDef = modelDefOf(model);
            plan.models.push(discovered(rel, modelTestInventory(modelDef)));
            problems.push(...modelFileProblems(plan, rel, modelDef));
         } catch (error) {
            const message =
               error instanceof Error ? error.message : String(error);
            problems.push({
               severity: "error",
               code: "test-not-run",
               message: `${rel} does not compile on fixtures, so its tests did not run: ${firstLine(message)}${missingTableHint(message)}`,
               environment: plan.environment,
               package: plan.name,
               file: displayPath(plan, rel),
            });
         }
      }
   } finally {
      for (const conn of opened.values()) await conn.close().catch(() => {});
   }
}

function firstLine(text: string): string {
   return (
      text
         .split("\n")
         .map((l) => l.trim())
         .find(
            (l) =>
               l !== "" &&
               !/^error\(s\) compiling model/i.test(l) &&
               !/^FILE:/.test(l),
         ) ?? text
   );
}

/** A friendlier word for the one compile error a missing fixture causes. */
function missingTableHint(message: string): string {
   const m = /Table with name (\S+) does not exist/i.exec(message);
   return m
      ? `; no fixture stands in for table ${m[1].replace(/[!"]/g, "")}: add tests/fixtures/<set>/<connection>.${m[1].replace(/[!"]/g, "")}.csv`
      : "";
}

function displayPath(
   plan: { dir: string },
   rel: string,
   cwd = process.cwd(),
): string {
   const p = path.relative(cwd, path.join(plan.dir, rel));
   return p.startsWith("..") ? path.join(plan.dir, rel) : p;
}

/** The set a test runs in: its own `fixtures=`, the package's, `default`, or the only one. */
function setFor(
   test: TestDeclaration,
   plan: PackagePlan,
): { set?: FixtureSet; missing?: string } {
   const named = test.setup.fixtures ?? plan.manifest.fixtures;
   if (named !== undefined) {
      const set = plan.sets.get(named);
      return set ? { set } : { missing: named };
   }
   const fallback =
      plan.sets.get(DEFAULT_FIXTURE_SET) ??
      (plan.sets.size === 1 ? [...plan.sets.values()][0] : undefined);
   return { set: fallback };
}

/** The source or named query a test reads. */
function sourceOf(test: TestDeclaration): string {
   return test.placement === "query"
      ? test.subject
      : test.subject.split(".")[0];
}

/** Whether `set` covers `source` whole (fixture_coverage.ts). */
/** Each set's coverage of a package, computed once per run. */
const coverageBySet = new WeakMap<
   PackageStatements,
   WeakMap<FixtureSet, Coverage>
>();

function coversSource(
   plan: PackagePlan,
   set: FixtureSet,
   source: string,
   file: string,
): boolean {
   if (!plan.statements) return true;
   let bySet = coverageBySet.get(plan.statements);
   if (!bySet) {
      bySet = new WeakMap();
      coverageBySet.set(plan.statements, bySet);
   }
   let coverage = bySet.get(set);
   if (!coverage) {
      coverage = coverageOf(plan.statements, (h) => set.tables.has(h));
      bySet.set(set, coverage);
   }
   return uncoveredIn(coverage, file, source) === undefined;
}

function baseSet(plan: PackagePlan): FixtureSet | undefined {
   if (plan.manifest.fixtures) return plan.sets.get(plan.manifest.fixtures);
   return (
      plan.sets.get(DEFAULT_FIXTURE_SET) ??
      (plan.sets.size === 1 ? [...plan.sets.values()][0] : undefined)
   );
}

/** A group's identity across the run: its package's, and its data and clock. */
function groupId(group: GroupEnvironment): string {
   return JSON.stringify([group.plan.environment, group.plan.name, group.key]);
}

function groupKey(
   set: FixtureSet | undefined,
   inline: unknown,
   now?: string,
   tz?: string,
): string {
   return JSON.stringify([set?.name ?? null, inline, now ?? null, tz ?? null]);
}

/**
 * A test's audience under the severity in force (D5): a default follows an
 * override's severity, a written `audience=` stays.
 */
function audienceOf(
   test: TestDeclaration,
   severity: "error" | "warn" | undefined,
): TestDeclaration["audience"] {
   if (test.audienceWritten || severity === undefined) return test.audience;
   return severity === "error" ? "readers" : "maintainers";
}

/** A result for a test that never reached the executor. */
function resultOf(
   test: TestDeclaration,
   plan: PackagePlan,
   model: string,
   on: "fixtures" | "data",
   over: Partial<TestResult>,
): TestResult {
   const override = plan.manifest.overrides[test.name] ?? {};
   const line = test.at ? test.at.range.start.line + 1 : undefined;
   const column = test.at ? test.at.range.start.character + 1 : undefined;
   return {
      name: test.name,
      subject: test.subject,
      kind: test.check.kind === "query" ? "query" : test.check.check.kind,
      status: "not_run",
      severity: override.severity ?? test.severity,
      failures: 0,
      maxFailures: override.max_failures ?? test.maxFailures,
      ...(test.description ? { description: test.description } : {}),
      audience: audienceOf(test, override.severity),
      runAs: test.runAs,
      on,
      tags: test.tags,
      environment: plan.environment,
      package: plan.name,
      model,
      file: displayPath(plan, model),
      ...(line !== undefined ? { line, column } : {}),
      ...(test.caseId ? { caseId: test.caseId } : {}),
      durationMs: 0,
      details: [],
      affects: [],
      ...over,
   };
}

/** Read the config a run starts from: its environments' local packages. */
function readConfig(
   configPath: string,
   problems: RunProblem[],
   on: "fixtures" | "data",
): {
   environments: {
      name: string;
      packages: { name: string; dir: string }[];
      connections: string[];
      connectionSettings: string;
   }[];
} {
   type RawEnvironment = {
      name: string;
      packages?: { name: string; location: string }[];
      connections?: { name: string }[];
   };
   const parsed = JSON.parse(fs.readFileSync(configPath, "utf8")) as {
      environments?: RawEnvironment[];
      projects?: RawEnvironment[];
   };
   // As the server reads it: the deprecated `projects` key accepted, and
   // each package's `${VAR}` substituted. A connection's own variables are
   // left as written: a fixture run replaces every connection, so it needs
   // none of them, and a data run's load reads them itself.
   const raw = {
      environments: (parsed.environments ?? parsed.projects ?? []).map(
         (env) => ({
            ...env,
            packages: expandedConfig(env.packages ?? []) as {
               name: string;
               location: string;
            }[],
         }),
      ),
   };
   const base = path.dirname(path.resolve(configPath));
   return {
      environments: (raw.environments ?? []).map((env) => ({
         name: env.name,
         connections: (env.connections ?? []).map((c) => c.name),
         connectionSettings: JSON.stringify(env.connections ?? []),
         packages: (env.packages ?? []).flatMap((p) => {
            const loc = p.location ?? "";
            if (
               /^[a-z][a-z0-9+.-]*:\/\//i.test(loc) &&
               !loc.startsWith("file://")
            ) {
               // A fixture run loads only the packages it can test, so this
               // one is not compiled either: that fails the run, as plain
               // --check would fail on it. A data run loads the config as
               // written, which compiles it.
               problems.push({
                  severity: on === "fixtures" ? "error" : "warn",
                  code: "test-not-run",
                  message:
                     on === "fixtures"
                        ? `${env.name}/${p.name} is read from ${loc}; a fixture run reads a package from a local directory, so it was neither compiled nor tested: check it with --check alone, or point the config at a local checkout`
                        : `${env.name}/${p.name} is read from ${loc}; a test run reads a package's tests from a local directory, so its tests did not run`,
                  environment: env.name,
                  package: p.name,
               });
               return [];
            }
            const dir = loc.startsWith("file://")
               ? fileURLToPath(loc)
               : path.resolve(base, loc);
            return [{ name: p.name, dir }];
         }),
      })),
   };
}

/**
 * Plan a run: read every local package's tests and fixtures, and, on
 * fixtures, the environments the load needs. Writes nothing.
 */
export async function planRun(
   configPath: string,
   options: TestRunOptions,
   scratch: string,
): Promise<{
   plans: PackagePlan[];
   groups: GroupEnvironment[];
   problems: RunProblem[];
}> {
   const problems: RunProblem[] = [];
   const config = readConfig(configPath, problems, options.on);
   const plans: PackagePlan[] = [];
   for (const env of config.environments) {
      for (const pkg of env.packages) {
         const where = { environment: env.name, package: pkg.name };
         const plan: PackagePlan = {
            environment: env.name,
            name: pkg.name,
            dir: pkg.dir,
            connections: env.connections,
            connectionSettings: env.connectionSettings,
            manifest: readManifest(pkg.dir, problems, where),
            sets: new Map(),
            models: [],
            planned: [],
            addresses: new Map(),
            results: [],
         };
         if (options.on === "fixtures") {
            const read = readFixtureSets(pkg.dir);
            plan.sets = read.sets;
            problems.push(...read.problems.map((p) => fixtureProblem(p, plan)));
            // Discovery reads schemas only: the union of every set's tables.
            const union: FixtureSet = {
               name: "__discovery",
               dir: "",
               tables: new Map(),
               defaults: {},
            };
            for (const set of plan.sets.values()) {
               for (const [k, t] of set.tables)
                  if (!union.tables.has(k)) union.tables.set(k, t);
               Object.assign(union.defaults, set.defaults);
            }
            const discoveryDir = path.join(
               scratch,
               "discovery",
               env.name,
               pkg.name,
            );
            const built = await buildFixtureDatabases(
               { set: union, inline: [] },
               plan.connections,
               discoveryDir,
               {},
            );
            plan.statements = readStatements(
               new Map(
                  modelFiles(plan.dir).map((rel) => [
                     rel,
                     // Confined to the package, as a load reads it; a
                     // file it refuses reads as empty here, and discovery
                     // reports it.
                     (() => {
                        try {
                           return readPackageURLSync(
                              plan.dir,
                              pathToFileURL(path.join(plan.dir, rel)),
                           );
                        } catch {
                           return "";
                        }
                     })(),
                  ]),
               ),
               plan.connections,
            );
            // A source no set covers is left out of discovery, so a file's
            // covered sources still declare their tests.
            const reachable = coverageOf(plan.statements, (h) =>
               union.tables.has(h),
            );
            await discoverOnFixtures(
               plan,
               new Map(
                  built.connections.map((c) => [c.connection, c.setupSQL]),
               ),
               problems,
               reachable.reduced,
               discoveryDir,
            );
            // Its tests are never declared, so the setup error says so.
            const lost = incompleteMessage(
               baseSet(plan)?.name,
               reachable.tested,
            );
            if (lost)
               problems.push({
                  severity: "error",
                  code: "fixture-set-incomplete",
                  message: lost,
                  environment: plan.environment,
                  package: plan.name,
               });
         }
         plans.push(plan);
      }
   }
   const groups: GroupEnvironment[] = [];
   if (options.on === "fixtures") {
      const multi = new Map<string, number>();
      for (const p of plans)
         multi.set(p.environment, (multi.get(p.environment) ?? 0) + 1);
      // Group names share one namespace with the config's environments, so a
      // generated `e__t1` never takes an environment's own name (or
      // another group's), and each maps back to one environment.
      const taken = new Set(plans.map((p) => p.environment));
      const allocate = (wanted: string): string => {
         let name = wanted;
         for (let i = 2; taken.has(name); i++) name = `${wanted}_${i}`;
         taken.add(name);
         return name;
      };
      for (const plan of plans) {
         const base = baseSet(plan);
         const baseName =
            multi.get(plan.environment) === 1
               ? plan.environment
               : allocate(`${plan.environment}__${plan.name}`);
         const baseKey = groupKey(base, [], base?.now, base?.timezone);
         const byKey = new Map<string, GroupEnvironment>([
            [
               baseKey,
               {
                  name: baseName,
                  plan,
                  key: baseKey,
                  set: base,
                  inline: [],
                  now: base?.now,
                  timezone: base?.timezone,
                  base: true,
               },
            ],
         ]);
         const { duplicates, skip } = planNames(
            plan.models,
            plan.manifest.joins,
         );
         for (const model of plan.models) {
            for (const test of model.tests) {
               if (!runsOn(test, "fixtures") || skip.has(test)) continue;
               const dupFiles = duplicates.get(test.name);
               if (dupFiles) {
                  plan.results.push(
                     duplicateResult(
                        test,
                        plan,
                        model.path,
                        "fixtures",
                        dupFiles,
                     ),
                  );
                  continue;
               }
               const { set, missing } = setFor(test, plan);
               // A check that defaulted to both runs on fixtures only where
               // fixtures can judge it: a set that covers the tested source
               // whole, and, for recency, a frozen clock. Written `on=`
               // always runs, and says why it could not.
               if (
                  !test.onWritten &&
                  missing === undefined &&
                  (set === undefined ||
                     !coversSource(plan, set, sourceOf(test), model.path) ||
                     (test.check.kind === "field" &&
                        test.check.check.kind === "recency" &&
                        (test.setup.now ?? set.now) === undefined))
               )
                  continue;
               if (missing !== undefined) {
                  plan.results.push(
                     resultOf(test, plan, model.path, "fixtures", {
                        status: "invalid",
                        message: `it names fixture set "${missing}", and ${plan.name} has ${plan.sets.size === 0 ? "none" : [...plan.sets.keys()].map((n) => `"${n}"`).join(", ")}`,
                     }),
                  );
                  continue;
               }
               if (!picked(options, plan, test, model, set?.dir)) continue;
               const now = test.setup.now ?? set?.now;
               const timezone = test.setup.timezone ?? set?.timezone;
               const key = groupKey(set, test.setup.fixtureRows, now, timezone);
               if (!byKey.has(key)) {
                  byKey.set(key, {
                     name: allocate(`${baseName}__t${byKey.size}`),
                     plan,
                     key,
                     set,
                     inline: test.setup.fixtureRows,
                     now,
                     timezone,
                     base: false,
                  });
               }
               plan.planned.push({ test, model, group: key });
            }
         }
         groups.push(...byKey.values());
      }
   }
   return { plans, groups, problems };
}

/**
 * Whether the run picks `test`: a selector (a name, `tag:`, `path:`,
 * `source:`, `changed` or `last-failed`) when any is given, then the shard.
 * Records the test's content address on the plan, for the state.
 */
function picked(
   options: TestRunOptions,
   plan: PackagePlan,
   test: TestDeclaration,
   model: DiscoveredModel,
   fixtureDir?: string,
): boolean {
   // Only a run with state (the CLI's) or a shard reads an address: a
   // server run does not read every model file the test reaches.
   if (!options.state && !options.shard) {
      return (
         options.select.length === 0 ||
         options.select.some((s) =>
            selects(s, test, model.path, model.querySource),
         )
      );
   }
   // The address covers what decides the verdict, an override included.
   const address = contentAddress({
      test: effectiveTest(test, plan),
      packageDir: plan.dir,
      modelPath: model.path,
      ...(fixtureDir ? { fixtureDir } : {}),
      // A data run reads the package's givens (execute.ts): a change to
      // one is a change to the test.
      ...(options.on === "data"
         ? {
              givens: plan.manifest.givens,
              ...(plan.connectionSettings !== undefined
                 ? { connections: plan.connectionSettings }
                 : {}),
           }
         : {}),
   });
   plan.addresses.set(test.name, address);
   const entry =
      options.state?.tests[
         stateKey(options.on, plan.environment, plan.name, test.name)
      ];
   if (
      options.select.length > 0 &&
      !options.select.some(
         (s) =>
            selectsByState(s, address, entry) ??
            selects(s, test, model.path, model.querySource),
      )
   )
      return false;
   return !options.shard || inShard(address, options.shard);
}

/** A test with `publisher.json`'s override for it applied. */
function effectiveTest(
   test: TestDeclaration,
   plan: PackagePlan,
): TestDeclaration {
   const override = plan.manifest.overrides[test.name] ?? {};
   return {
      ...test,
      severity: override.severity ?? test.severity,
      maxFailures: override.max_failures ?? test.maxFailures,
   };
}

/** A generated join-integrity test (T5), by what it checks, not by a tag an author may also write. */
export function isGeneratedJoinTest(test: TestDeclaration): boolean {
   return (
      test.check.kind === "field" && test.check.check.kind === "join_fanout"
   );
}

/**
 * Which of a package's tests a run considers, and which names collide. A
 * name is a test's key in the state and the results, so two declarations
 * under one name would keep one result: each such name maps to the files
 * that declare it, one file twice included (an authored test that takes a
 * generated join test's name). Generated join tests are left out when
 * `tests.joins` is false, before names are compared; one join declaration
 * a model re-exports from another counts once, run from the first file in
 * path order (`skip` holds its other copies).
 */
function planNames(
   models: readonly DiscoveredModel[],
   joins: boolean | undefined,
): {
   duplicates: Map<string, string[]>;
   skip: Set<TestDeclaration>;
} {
   const skip = new Set<TestDeclaration>();
   const owners = new Map<string, TestDeclaration>();
   const declarations = new Map<string, { files: string[]; count: number }>();
   for (const m of [...models].sort((a, b) => a.path.localeCompare(b.path))) {
      for (const t of m.tests) {
         if (isGeneratedJoinTest(t)) {
            if (joins === false) {
               skip.add(t);
               continue;
            }
            const identity = t.at
               ? JSON.stringify([t.name, t.at.url, t.at.range.start])
               : undefined;
            if (identity !== undefined) {
               if (owners.has(identity)) {
                  skip.add(t);
                  continue;
               }
               owners.set(identity, t);
            }
         }
         const d = declarations.get(t.name) ?? { files: [], count: 0 };
         d.count++;
         if (!d.files.includes(m.path)) d.files.push(m.path);
         declarations.set(t.name, d);
      }
   }
   return {
      duplicates: new Map(
         [...declarations]
            .filter(([, d]) => d.count > 1)
            .map(([name, d]) => [name, [...d.files].sort()]),
      ),
      skip,
   };
}

/** The result of a test whose name another file of its package also declares. */
function duplicateResult(
   test: TestDeclaration,
   plan: PackagePlan,
   model: string,
   on: "fixtures" | "data",
   files: string[],
): TestResult {
   return resultOf(test, plan, model, on, {
      status: "invalid",
      message:
         files.length === 1
            ? `${files[0]} declares two tests named "${test.name}" (a generated join test takes its join's name): give the written one its own name=`
            : `${files.join(" and ")} each declare a test named "${test.name}": give each its own name=`,
   });
}

function runsOn(test: TestDeclaration, on: "fixtures" | "data"): boolean {
   return test.on === "both" || test.on === on;
}

function fixtureProblem(p: FixtureProblem, plan: PackagePlan): RunProblem {
   return {
      severity: "error",
      code: p.code,
      message: p.set ? `fixture set ${p.set}: ${p.message}` : p.message,
      environment: plan.environment,
      package: plan.name,
      ...(p.file
         ? { file: displayPath(plan, path.relative(plan.dir, p.file)) }
         : {}),
   };
}

/**
 * Write each group's fixture databases under the temporary root, and the
 * config that loads them. Returns the config's path.
 */
export async function prepareFixtureLoad(
   root: string,
   groups: GroupEnvironment[],
   problems: RunProblem[],
   groupProblems: Map<string, string[]>,
): Promise<string> {
   const environments = [];
   for (const group of groups) {
      const dir = path.join(root, PUBLISHER_DATA_DIR, group.name, ".fixtures");
      const built = await buildFixtureDatabases(
         { set: group.set, inline: group.inline },
         group.plan.connections,
         dir,
         { now: group.now, timezone: group.timezone },
      );
      if (built.problems.length > 0) {
         // A problem with a test's own rows fails that group's tests only.
         if (group.base)
            problems.push(
               ...built.problems.map((p) => fixtureProblem(p, group.plan)),
            );
         else
            groupProblems.set(
               groupId(group),
               built.problems.map((p) => p.message),
            );
      }
      // Fixtures cover a source whole or not at all (3.2): an uncovered
      // source is blanked from this group's copy of the package, so the
      // ones it covers load and run, and its tests are a setup error.
      let location = group.plan.dir;
      if (group.plan.statements) {
         const inline = new Set((group.inline ?? []).map((f) => f.table));
         const coverage = coverageOf(
            group.plan.statements,
            (h) => (group.set?.tables.has(h) ?? false) || inline.has(h),
         );
         if (coverage.reduced.size > 0) {
            location = path.join(root, ".fixture-views", group.name);
            fs.cpSync(group.plan.dir, location, {
               recursive: true,
               filter: (src) =>
                  !["node_modules", ".git"].includes(path.basename(src)),
            });
            for (const [rel, text] of coverage.reduced) {
               // A model the copy holds as a link points into the package:
               // the reduction replaces the link, never writes through it.
               const file = path.join(location, rel);
               if (
                  fs
                     .lstatSync(file, { throwIfNoEntry: false })
                     ?.isSymbolicLink()
               )
                  fs.unlinkSync(file);
               fs.writeFileSync(file, text);
            }
            group.uncovered = coverage;
            const incomplete = incompleteProblem(group, coverage);
            if (incomplete) problems.push(incomplete);
         }
      }
      environments.push({
         name: group.name,
         packages: [{ name: group.plan.name, location }],
         connections: built.connections.map((c) => ({
            name: c.connection,
            type: "duckdb",
            duckdbConnection: { setupSQL: c.setupSQL },
         })),
      });
   }
   const configPath = path.join(root, "publisher.test.config.json");
   fs.writeFileSync(
      configPath,
      JSON.stringify({ frozenConfig: true, environments }, null, 2),
   );
   return configPath;
}

/**
 * One `fixture-set-incomplete` setup error for a group: every handle its
 * fixtures lack that a source one of its tests reads needs. None when no
 * test of the group reads an uncovered source.
 */
function incompleteProblem(
   group: GroupEnvironment,
   coverage: Coverage,
): RunProblem | undefined {
   const tested = new Map<string, string[]>();
   for (const p of group.plan.planned) {
      if (p.group !== group.key) continue;
      const source = sourceOf(p.test);
      const lacks = uncoveredIn(coverage, p.model.path, source);
      if (lacks) tested.set(source, lacks);
   }
   const message = incompleteMessage(
      group.set?.name,
      tested,
      group.set === undefined,
   );
   return message
      ? {
           severity: "error",
           code: "fixture-set-incomplete",
           message,
           environment: group.plan.environment,
           package: group.plan.name,
        }
      : undefined;
}

/** The setup error's words: every missing handle, and the sources it leaves untested. */
function incompleteMessage(
   setName: string | undefined,
   tested: Map<string, string[]>,
   inlineOnly = false,
): string | undefined {
   if (tested.size === 0) return undefined;
   const handles = [...new Set([...tested.values()].flat())].sort();
   const sources = [...tested.keys()].sort();
   const where = inlineOnly
      ? "the test's fixture_rows"
      : setName
        ? `fixture set "${setName}"`
        : "no fixture set";
   return `${where} has no fixture for ${handles.join(", ")}, which ${sources.join(", ")} ${sources.length === 1 ? "reads" : "read"}, so ${sources.length === 1 ? "its" : "their"} tests did not run: a set covers a tested source whole. Add ${handles.map((h) => `${FIXTURES_DIRECTORY}/${setName ?? "<set>"}/${h}.csv`).join(", ")}`;
}

/** Publisher's own query path, as a test sees it. */
function queryPort(
   store: EnvironmentStore,
   environmentName: string,
   packageName: string,
   versionId: string | undefined,
   shared: QueryUseCase | undefined,
   identity: { caller?: string; testRunId?: string } = {},
   /** Whether a system test's query may skip `#(authorize)` (D6). */
   bypass: boolean = true,
): QueryPort {
   const useCase = shared ?? new QueryUseCase(store, new QuerySlots());
   return {
      async run(request: QueryRequest): Promise<QueryAnswer> {
         try {
            return await useCase.run(
               {
                  environmentName,
                  packageName,
                  ...(versionId !== undefined
                     ? { version: VersionRef.of(versionId) }
                     : {}),
                  modelPath: request.modelPath,
                  ...(request.queryName
                     ? { queryName: request.queryName }
                     : {}),
                  ...(request.query ? { query: request.query } : {}),
                  ...(request.sourceName
                     ? { sourceName: request.sourceName }
                     : {}),
                  givens: request.givens as never,
                  bypassAuthorize: request.system && bypass,
                  includeHiddenFilesAndSources: request.liftSurface,
                  identity,
               },
               {
                  ...REST_QUERY_OPTIONS,
                  shape: "compact",
                  querySlotLabel: "test",
               },
               ({ result }) => {
                  const keys: string[] = [];
                  const columns: string[] = [];
                  const temporal: string[] = [];
                  for (const f of result.result.schema?.fields ?? []) {
                     columns.push(f.name);
                     if (f.kind !== "dimension") continue;
                     keys.push(f.name);
                     const kind = (f.type as { kind?: string }).kind ?? "";
                     if (/^(date|timestamp|timestamptz)_type$/.test(kind)) {
                        temporal.push(f.name);
                     }
                  }
                  const rows = (result.compactResult ?? []) as Row[];
                  return {
                     rows,
                     sql: result.result.sql,
                     keys,
                     columns,
                     temporal,
                     connection: result.result.connection_name,
                     // Cut at the server's default cap, not a limit the
                     // query wrote: the rows may not be the whole answer.
                     ...(result.rowLimitSource === "server_default" &&
                     rows.length >= result.rowLimit
                        ? { capped: result.rowLimit }
                        : {}),
                  };
               },
            );
         } catch (error) {
            const { status, json } = internalErrorToHttpError(error as Error, {
               log: false,
            });
            const body = json as unknown as {
               reason?: unknown;
               message?: string;
            };
            const code =
               typeof body.reason === "string"
                  ? body.reason
                  : (error as { code?: unknown }).code;
            return {
               refused: {
                  outcome: outcomeOf(error, status),
                  ...(typeof code === "string" ? { code } : {}),
                  message:
                     body.message ??
                     (error instanceof Error ? error.message : String(error)),
               },
            };
         }
      },
   };
}

/** Run every planned test against a loaded store. */
export async function runPlanned(
   store: EnvironmentStore,
   plans: PackagePlan[],
   groups: GroupEnvironment[],
   options: TestRunOptions,
   groupProblems: Map<string, string[]>,
   loadErrors: Map<string, string>,
   problems: RunProblem[],
): Promise<RunSummary> {
   const started = performance.now();
   const goldensRead = new Map<PackagePlan, Set<string>>();
   const work: {
      plan: PackagePlan;
      test: TestDeclaration;
      model: DiscoveredModel;
      environment: string;
      group?: GroupEnvironment;
   }[] = [];
   if (options.on === "fixtures") {
      const byKey = new Map(
         groups.map((g) => [
            `${g.plan.environment}/${g.plan.name}/${g.key}`,
            g,
         ]),
      );
      for (const plan of plans) {
         for (const p of plan.planned) {
            const group = byKey.get(
               `${plan.environment}/${plan.name}/${p.group}`,
            )!;
            work.push({
               plan,
               test: p.test,
               model: p.model,
               environment: group.name,
               group,
            });
         }
      }
   } else {
      // Data: discover from the loaded models themselves.
      for (const plan of plans) {
         const env = await store
            .getEnvironment(parseEnvironmentName(plan.environment))
            .catch(() => undefined);
         const pkg = env
            ? await env
                 .getPackage(
                    parsePackageName(plan.name),
                    false,
                    plan.versionId !== undefined
                       ? { versionId: VersionRef.of(plan.versionId) }
                       : {},
                 )
                 .catch(() => undefined)
            : undefined;
         if (!pkg) continue;
         // Every query reads the version discovery read, when it has one.
         plan.versionId ??= pkg.getVersionId();
         // The package load worker read each model's tests as it compiled
         // it: nothing here walks a model.
         for (const rel of pkg.getModelPaths()) {
            if (!rel.endsWith(".malloy")) continue;
            const model = pkg.getModel(rel);
            const inventory = model?.testInventory();
            if (inventory) plan.models.push(discovered(rel, inventory));
            // What the load leaves to a test run: a test file's own note
            // findings, read here (a test run is the one load of the file),
            // and a serving model that imports a test file.
            const modelDef = model?.getModelDef();
            if (modelDef) {
               problems.push(...modelFileProblems(plan, rel, modelDef));
            }
         }
         const { duplicates, skip } = planNames(
            plan.models,
            plan.manifest.joins,
         );
         for (const model of plan.models) {
            for (const test of model.tests) {
               if (!runsOn(test, "data") || skip.has(test)) continue;
               const dupFiles = duplicates.get(test.name);
               if (dupFiles) {
                  plan.results.push(
                     duplicateResult(test, plan, model.path, "data", dupFiles),
                  );
                  continue;
               }
               if (!picked(options, plan, test, model)) continue;
               work.push({ plan, test, model, environment: plan.environment });
            }
         }
      }
   }

   for (const item of shuffle(work, options.seed)) {
      const { plan, test, model } = item;
      const t0 = performance.now();
      const loadError =
         loadErrors.get(loadErrorKey(item.environment, plan.name)) ??
         loadErrors.get(loadErrorKey(item.environment));
      const ownRows = item.group
         ? groupProblems.get(groupId(item.group))
         : undefined;
      let result: TestResult;
      const lacks = item.group?.uncovered
         ? uncoveredIn(item.group.uncovered, model.path, sourceOf(test))
         : undefined;
      if (lacks) {
         result = resultOf(test, plan, model.path, options.on, {
            status: "not_run",
            reason: "fixture_set_incomplete",
            message: `its fixtures lack ${lacks.join(", ")}, which ${sourceOf(test)} reads (fixture-set-incomplete)`,
         });
      } else if (loadError !== undefined || ownRows) {
         // The load's own finding says why, once; each test says only that.
         result = resultOf(test, plan, model.path, options.on, {
            status: ownRows ? "invalid" : "not_run",
            message: ownRows
               ? `its fixture rows do not load: ${ownRows.join("; ")}`
               : item.group && !item.group.base
                 ? `${plan.name} did not load on this test's fixtures: ${truncate(loadError ?? "", 160)}`
                 : `${plan.name} did not load (see its load error above)`,
         });
      } else {
         const reads = goldensRead.get(plan) ?? new Set<string>();
         goldensRead.set(plan, reads);
         const effective = effectiveTest(test, plan);
         const bypass = plan.bypass ?? true;
         const ctx: TestContext = {
            mode: options.on,
            bypass,
            packageDir: plan.dir,
            modelPath: model.path,
            inTestFile: model.inTestFile,
            ordered: model.ordered,
            affects: model.affects,
            ...(item.group?.now ? { now: item.group.now } : {}),
            ...(item.group?.set ? { fixtureSet: item.group.set.name } : {}),
            defaultGivens: options.on === "data" ? plan.manifest.givens : {},
            // A request's givens reach the tests that run as the caller only:
            // a system test's givens are the package's own (D6).
            requestGivens:
               options.on === "data" ? (plan.requestGivens ?? {}) : {},
            secureGivens: model.secureGivens,
            update: options.update && !options.ci,
            goldensRead: reads,
         };
         let outcome = await executeTest(
            effective,
            ctx,
            queryPort(
               store,
               item.environment,
               plan.name,
               plan.versionId,
               options.useCase,
               options.identity,
               bypass,
            ),
         );
         // D6: a system test reaches a gated source only through the
         // data-management bypass, which this run did not carry.
         if (
            !bypass &&
            effective.runAs === "system" &&
            outcome.status === "not_run" &&
            outcome.reason?.startsWith("denied_lock")
         ) {
            const { reasonCode: _code, ...rest } = outcome;
            outcome = {
               ...rest,
               reason: "no_bypass",
               message: `it runs as the system, and ${test.subject.split(".")[0]} is gated: the run needs the data-management bypass (${plan.surface === "mcp" ? "MCP accepts none: start it over REST with the x-publisher-bypass-authorize header, or from CI" : "send the x-publisher-bypass-authorize header"}), or write run_as="caller" with givens that pass the gate`,
            };
         }
         result = resultOf(effective, plan, model.path, options.on, {
            ...outcome,
            ...(item.group?.set ? { fixtureSet: item.group.set.name } : {}),
            affects:
               outcome.status === "failed" ||
               outcome.status === "passed" ||
               outcome.status === "xfailed"
                  ? model.affects(test.subject)
                  : [],
         });
      }
      result.durationMs = performance.now() - t0;
      // What its name leaves out, the value allowed and the value found, for every
      // result the executor judged.
      if (["passed", "failed", "xfailed", "xpassed"].includes(result.status)) {
         const c = criteriaOf({ ...test, maxFailures: result.maxFailures });
         result.settings = c.details;
         result.expected = c.expected;
         result.measure = c.measure;
         result.actual ??= String(result.failures);
      }
      const address = plan.addresses.get(test.name);
      if (address !== undefined) result.address = address;
      // The source it reads, whose gate a shared record answers to (D6).
      const source =
         test.placement === "query"
            ? model.querySource(test.subject)
            : test.subject.split(".")[0];
      if (source !== undefined) result.source = source;
      const check = test.check.kind === "field" ? test.check.check : undefined;
      const alsoReads =
         check?.kind === "relationships"
            ? check.to.map((t) => t.split(".")[0])
            : check?.kind === "join_fanout" && check.target
              ? [check.target]
              : [];
      if (alsoReads.length > 0) result.alsoReads = [...new Set(alsoReads)];
      plan.results.push(result);
   }

   // An override that names no test changes nothing: say so.
   for (const plan of plans) {
      if (plan.models.length === 0) continue;
      const names = new Set(
         plan.models.flatMap((m) => m.tests.map((t) => t.name)),
      );
      for (const name of Object.keys(plan.manifest.overrides)) {
         if (names.has(name)) continue;
         const near = [...names].find(
            (n) => n.split(".").slice(-1)[0] === name.split(".").slice(-1)[0],
         );
         problems.push({
            severity: "warn",
            code: "test-override-unmatched",
            model: "publisher.json",
            message: `publisher.json tests.overrides["${name}"] names no test, so it changes nothing${near ? ` (did you mean "${near}"?)` : ""}`,
            environment: plan.environment,
            package: plan.name,
            file: displayPath(plan, "publisher.json"),
         });
      }
   }

   // Goldens: orphans, and leftovers under CI. An orphan is a file no
   // declared test names, whether or not that test ran.
   for (const plan of plans) {
      const expected = path.join(plan.dir, "tests", "expected");
      if (!fs.existsSync(expected)) continue;
      const read = new Set<string>(
         plan.models.flatMap((m) =>
            m.tests.flatMap((t) =>
               t.check.kind === "query" && t.check.expect.kind === "file"
                  ? [t.check.expect.file]
                  : [],
            ),
         ),
      );
      for (const file of walkFiles(expected)) {
         const rel = path.relative(plan.dir, file).split(path.sep).join("/");
         const where = {
            environment: plan.environment,
            package: plan.name,
            file: displayPath(plan, rel),
         };
         if (rel.endsWith(".new")) {
            if (options.ci) {
               problems.push({
                  severity: "error",
                  code: "test-golden-pending",
                  message: `${rel} is an expectation nobody reviewed: accept it by renaming it over the golden, or delete it`,
                  ...where,
               });
            }
            continue;
         }
         if (
            options.on === "fixtures" &&
            plan.models.length > 0 &&
            !read.has(rel)
         ) {
            problems.push({
               severity: "error",
               code: "test-golden-orphan",
               message: `${rel} is named by no test, so it checks nothing: delete it, or point a test's expect.file at it`,
               ...where,
            });
         }
      }
   }

   const results = plans.flatMap((p) => p.results);
   // A selection that picks nothing checked nothing: a typo ("tags:x") must
   // not pass green. `changed` and `last-failed` may rightly pick nothing,
   // and so may one shard of a run.
   if (
      results.length === 0 &&
      !options.shard &&
      options.select.some((s) => s !== CHANGED && s !== LAST_FAILED)
   ) {
      problems.push({
         severity: "error",
         code: "test-selection-empty",
         message: `the selection ${options.select.map((s) => JSON.stringify(s)).join(", ")} picks no ${options.on} test, so nothing was checked: a selector is a test name or glob, "tag:<tag>", "path:<glob>" or "source:<name>"`,
         ...(plans.length === 1
            ? { environment: plans[0].environment, package: plans[0].name }
            : {}),
      });
   }
   return {
      seed: options.seed,
      on: options.on,
      durationMs: performance.now() - started,
      results,
      problems,
   };
}

function walkFiles(dir: string): string[] {
   const out: string[] = [];
   for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) out.push(...walkFiles(full));
      else out.push(full);
   }
   return out;
}

/** A fresh seed when none is given. */
export function freshSeed(): number {
   return crypto.randomInt(1, 1_000_000);
}

/** A run id for the result records. */
export function runId(): string {
   return crypto.randomUUID();
}

/** A scratch directory the planner writes discovery databases into. */
export function scratchDirectory(): string {
   return fs.mkdtempSync(path.join(os.tmpdir(), "publisher-test-plan-"));
}

export { TEST_FILE_SUFFIX, isUnderTestsDirectory };

function truncate(text: string, max: number): string {
   return text.length > max ? `${text.slice(0, max - 1)}…` : text;
}

/**
 * The test files a server run cannot reach. A server loads no test file (the
 * skip rule in test_files.ts), so the tests in one run only in CI and from
 * the CLI. Each such file that holds a `#(test)` note is named in the run's
 * problems, so its tests are never left out without a word. Only the text is
 * read: nothing here compiles a model.
 */
export async function testFilesNotRunOnServer(
   dir: string,
   where: { environment: string; package: string },
): Promise<RunProblem[]> {
   const found: string[] = [];
   const walk = async (rel: string): Promise<void> => {
      let entries: fs.Dirent[];
      try {
         entries = await fs.promises.readdir(path.join(dir, rel), {
            withFileTypes: true,
         });
      } catch {
         return;
      }
      for (const entry of entries) {
         if (entry.name.startsWith(".") || entry.name === "node_modules")
            continue;
         const next = rel ? `${rel}/${entry.name}` : entry.name;
         if (entry.isDirectory()) {
            if (next === "tests/fixtures" || next === "tests/expected")
               continue;
            await walk(next);
         } else if (next.endsWith(".malloy") && isTestPath(next)) {
            const text = await fs.promises
               .readFile(path.join(dir, next), "utf8")
               .catch(() => "");
            if (/#\|?\(test\)/.test(text)) found.push(next);
         }
      }
   };
   await walk("");
   return found.sort().map((file) => ({
      severity: "warn" as const,
      code: "test-file-not-run",
      message: `${file} holds #(test) notes a server run does not run: a server loads no test file, so they run in CI and from the CLI (publisher --check --check-tests)`,
      ...where,
      model: file,
      file,
   }));
}

/** A data run of one package a serving server holds (`POST …/test-runs`). */
export interface DataRunRequest {
   environment: string;
   packageName: string;
   /** The package's directory, for its `publisher.json` `tests` block. */
   packageDir: string;
   versionId?: string;
   select: readonly string[];
   /** The request's givens: for the tests that run as the caller only (D6). */
   givens: Record<string, GivenValue>;
   surface: "rest" | "mcp";
   /** The request presented the data-management bypass (never over MCP). */
   bypass: boolean;
   seed: number;
   /** Recorded on each query's access record. */
   identity?: { caller?: string; testRunId?: string };
}

/**
 * Run a loaded package's data tests (`on="data"` and `on="both"`) through the
 * server's own query path, against its real connections.
 */
export async function runDataTests(
   store: EnvironmentStore,
   request: DataRunRequest,
   useCase?: QueryUseCase,
): Promise<RunSummary> {
   const problems: RunProblem[] = [];
   const where = {
      environment: request.environment,
      package: request.packageName,
   };
   const plan: PackagePlan = {
      environment: request.environment,
      name: request.packageName,
      dir: request.packageDir,
      connections: [],
      manifest: readManifest(request.packageDir, problems, where),
      sets: new Map(),
      models: [],
      planned: [],
      addresses: new Map(),
      results: [],
      ...(request.versionId !== undefined
         ? { versionId: request.versionId }
         : {}),
      surface: request.surface,
      bypass: request.bypass,
      requestGivens: request.givens,
   };
   problems.push(...(await testFilesNotRunOnServer(request.packageDir, where)));
   return runPlanned(
      store,
      [plan],
      [],
      {
         on: "data",
         select: request.select,
         seed: request.seed,
         update: false,
         ci: false,
         cwd: request.packageDir,
         ...(useCase ? { useCase } : {}),
         ...(request.identity ? { identity: request.identity } : {}),
      },
      new Map(),
      new Map(),
      problems,
   );
}
