// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package that asks for permits, over a real DuckDB: what a query's caller
 * and a build's run hear once a table changed.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   InputCheckPendingError,
   errorDetailFields,
   internalErrorToHttpError,
   SourceRefusedError,
} from "../../errors";
import { getMalloyErrorDetails } from "../../mcp/error_messages";
import { logger } from "../../logger";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../governance/access_record";
import { QueryPrivileges } from "../query/model_query_request";
import { describeOutputTypes } from "../extracts/describe_extract";
import type { PlannedExtract } from "../materialization/domain/extract_generation";
import { inputKey } from "../model/ir/column_reads";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";
import {
   managedSchemas,
   recordConnectionType,
} from "../connections/connection_type";
import { setInputCheckModeForTests } from "./binding_check";
import { asReadIn, readsOf } from "./columns_read";
import type { InputStanding } from "./input_state";
import type { ConnectionSettings } from "./connection_fit";
import { LiveChecks } from "./live_checks";
import { InputObservations } from "./observations";
import type { ContractStanding } from "./policy";
import { VersionPermits } from "./version_permits";

usePackageLoadPool();

const MODEL = `##! experimental { persistence access_modifiers sql_functions }
source: open_t is lake.table('t')
#(authorize) true
source: ruled is lake.table('t')
source: other is lake.table('u')
source: joined is other extend { join_one: t is open_t on j = t.k }
source: joins_ruled is other extend { join_one: r is ruled on j = r.k }
#(materialize)
source: summary is open_t -> { group_by: k }
#(materialize)
query: five_less is open_t -> { group_by: n is sql_number("5 -\${k}") }
source: narrow is lake.table('t') extend { accept: k }
source: narrower is narrow -> { group_by: k }
source: joins_narrow is other extend { join_one: n is narrow on j = n.k }
#(authorize) true
source: narrow_ruled is lake.table('t') extend { accept: k }
source: over_ruled is narrow_ruled -> { group_by: k }
source: uses_sql is lake.table('t') extend {
   accept: k
   dimension: twice is sql_number("2 * \${k}")
}
query: copied is open_t -> { select: k }
query: copied_summary is summary -> { select: k }
query: copied_other is other -> { select: j }
`;

const VERSION = { environmentId: "e", packageName: "shop", versionId: "1.0.0" };

let dir: string;
let lake: DuckDBConnection;
let pkg: Package;
let checks: LiveChecks;
/** How far the checks' clock is ahead. */
let ahead: number;
/** Whether the lake gives no answer to a check. */
let isDown: boolean;
/** When the settings of the lake were edited to lead to another place. */
let movedAt: Date | undefined;

/** The package of `files` over tables `t` and `u`, asking permits of checks of its own. */
async function open(files: Record<string, string>): Promise<void> {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "version-permits-"));
   writePackageFiles(dir, files, { manifest: { name: "shop" } });
   lake = new DuckDBConnection("lake", path.join(dir, "lake.duckdb"));
   await lake.runSQL("CREATE TABLE t AS SELECT 1::INTEGER AS k, 2 AS spare");
   await lake.runSQL("CREATE TABLE u AS SELECT 1::INTEGER AS j");
   const connections = new MalloyConfig({ connections: {} });
   const lakes = new FixedConnectionMap(new Map([["lake", lake]]), "lake");
   connections.wrapConnections(() => lakes);
   pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath: dir,
      connections,
      versionId: "1.0.0",
   });
   ahead = 0;
   isDown = false;
   movedAt = undefined;
   checks = new LiveChecks({
      observations: await InputObservations.open({
         listInputObservations: async () => [],
         putInputObservations: async () => {},
      }),
      connections: () => ({
         edits: () => 0,
         openedDialect: () => undefined,
         settings: () => ({
            config: {
               name: "lake",
               type: "duckdb",
               ...(movedAt && {
                  type: "motherduck",
                  motherduckConnection: { database: "elsewhere" },
               }),
            } as ConnectionSettings["config"],
            editedAt: movedAt ?? new Date(0),
         }),
         open: async () => {
            if (isDown) throw new Error("connect ECONNREFUSED");
            return lake;
         },
      }),
      describe: describeOutputTypes,
      intervalMs: () => 900_000,
      checkedByAge: ["duckdb", "motherduck"],
      clock: {
         now: () => new Date(Date.now() + ahead),
         after: (ms, then) => {
            const timer = setTimeout(then, ms);
            return () => clearTimeout(timer);
         },
      },
   });
   pkg.usePermits({
      checks,
      version: VERSION,
      loadedAt: () => new Date(0),
      judgedBy: () => ({ contract: "captured", hostOwned: false }),
      facts: () => [],
   });
   // Its models are in memory already, and ask the permits they were read with.
   for (const path of Object.keys(files)) {
      pkg["askPermitsFor"](path, pkg.getModel(path)!);
   }
}

async function close(): Promise<void> {
   await pkg.releaseConnections();
   await lake.close();
   fs.rmSync(dir, { recursive: true, force: true });
}

beforeEach(() => open({ "m.malloy": MODEL }));

afterEach(close);

const hold = () => checks.hold(VERSION, pkg.getInputContract()!);

const checkNow = () => checks.check(VERSION, async () => lake);

/** The query's rows, or the error it is refused with. */
const answer = (source: string, field = "k", modelPath = "m.malloy") =>
   pkg
      .getModel(modelPath)!
      .runQuery(unrecordedAudit(), {
         query: `run: ${source} -> { group_by: ${field} }`,
         filterParams: {},
         givens: {},
         responseShape: "compact",
      })
      .then(
         ({ compactResult }) => compactResult,
         (error: unknown) => error,
      );

const build = (source: string) => {
   const modelDef = pkg.getModel("m.malloy")!.getModelDef()!;
   return pkg.buildRefusal(source, modelDef.contents[source], modelDef);
};

/** The refusal of an extract; over a stored table it is built from `built`. */
const extract = (
   queryName: string,
   built?: string,
   planned?: Partial<Pick<PlannedExtract, "sql" | "inputs">>,
) => {
   const modelDef = pkg.getModel("m.malloy")!.getModelDef()!;
   return pkg.extractBuildRefusal(
      { modelPath: "m.malloy", queryName, ...planned } as PlannedExtract,
      built ? { query: modelDef.contents[built], modelDef } : undefined,
   );
};

describe("a package that asks for permits", () => {
   it("answers 503 INPUT_CHECK_PENDING while its contract is not held, to a build too", async () => {
      expect(await answer("open_t")).toBeInstanceOf(InputCheckPendingError);
      expect(await build("summary")).toBeInstanceOf(InputCheckPendingError);
   });

   it("answers and builds while the tables are as captured", async () => {
      hold();
      expect(await answer("open_t")).toEqual([{ k: 1 }]);
      expect(await answer("joined", "t.k")).toEqual([{ k: 1 }]);
      expect(await build("summary")).toBeUndefined();
   });

   it("refuses what reads the changed table, and nothing else", async () => {
      hold();
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      const refused = (await answer("open_t")) as SourceRefusedError;
      expect(refused).toBeInstanceOf(SourceRefusedError);
      expect(refused.sourceName).toBe("open_t");
      expect(refused.finding).toMatchObject({
         code: "load-type-field-mismatch",
         fields: [{ name: "k", expected: "number", found: "string" }],
      });
      // The operator's part stays out of what a caller hears.
      expect(refused.finding).not.toHaveProperty("detail");
      expect(await answer("joined", "j")).toBeInstanceOf(SourceRefusedError);
      expect(await answer("other", "j")).toEqual([{ j: 1 }]);
      const stopped = (await build("summary")) as SourceRefusedError;
      expect(stopped).toBeInstanceOf(SourceRefusedError);
      expect(stopped.input).toMatchObject({
         connectionName: "lake",
         handle: "t",
      });
   });

   it("refuses a query and a build with a minus directly before an argument once the connection is managed", async () => {
      hold();
      expect(await answer("five_less", "n")).toEqual([{ n: 4 }]);
      expect(await build("five_less")).toBeUndefined();
      recordConnectionType(lake, "duckdb", {
         managed: true,
         schemas: managedSchemas(),
      });
      expect(await answer("five_less", "n")).toBeInstanceOf(Error);
      expect(await build("five_less")).toBeInstanceOf(Error);
      expect(await answer("other", "j")).toEqual([{ j: 1 }]);
   });

   it("checks again beside a query that the database rejects", async () => {
      hold();
      expect(await answer("open_t")).toEqual([{ k: 1 }]);
      ahead = 2 * 60_000;
      await lake.runSQL("ALTER TABLE t DROP k");
      expect(await answer("open_t")).not.toBeInstanceOf(SourceRefusedError);
      // It is gone only when a second read, 3 seconds later, says so too.
      const until = Date.now() + 10_000;
      let last = await answer("open_t");
      while (!(last instanceof SourceRefusedError) && Date.now() < until) {
         await new Promise((next) => setTimeout(next, 200));
         last = await answer("open_t");
      }
      expect(last).toMatchObject({
         finding: {
            code: "load-type-field-missing",
            why: expect.stringContaining(
               "POST /environments/env/packages/shop/versions/1.0.0/checks",
            ),
         },
      });
   }, 15_000);

   it("checks nothing for a query that is wrong before the database sees it", async () => {
      hold();
      expect(await answer("open_t")).toEqual([{ k: 1 }]);
      ahead = 2 * 60_000;
      const read = spyOn(lake, "fetchSchemaForTables");
      try {
         expect(await answer("open_t", "kk")).toBeInstanceOf(Error);
         expect(await answer("open_t", "x is nope!number(k)")).toBeInstanceOf(
            Error,
         );
         expect(read).not.toHaveBeenCalled();
      } finally {
         read.mockRestore();
      }
   });

   it("refuses an extract by what it is built from and by what its query is on", async () => {
      hold();
      const t = { inputs: [inputKey("lake", "t")] };
      const u = { inputs: [inputKey("lake", "u")] };
      for (const [query, built, reads] of [
         ["copied", undefined, t],
         ["copied_summary", "copied_other", t],
         ["copied_other", undefined, u],
      ] as const) {
         expect([query, await extract(query, built, reads)]).toEqual([
            query,
            undefined,
         ]);
      }
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      const refused = await extract("copied", undefined, t);
      expect(refused).toBeInstanceOf(SourceRefusedError);
      expect((refused as SourceRefusedError).sourceName).toBe("copied");
      // Built from another table, over the stored table of the broken source.
      expect(await extract("copied_summary", "copied", t)).toBeInstanceOf(
         SourceRefusedError,
      );
      expect(await extract("copied_other", undefined, u)).toBeUndefined();
   });

   it("refuses a source for the columns that it reads, until they are put back", async () => {
      hold();
      const all = {
         narrow: "k",
         narrower: "k",
         joins_narrow: "j, n.k",
         open_t: "k",
         joined: "t.k",
         narrow_ruled: "k",
         over_ruled: "k",
         uses_sql: "twice",
      };
      const refused = async () => {
         const names: string[] = [];
         for (const [source, field] of Object.entries(all)) {
            const got = await answer(source, field);
            if (got instanceof SourceRefusedError) names.push(source);
            else expect([source, got]).toEqual([source, expect.any(Array)]);
         }
         return names;
      };
      // Any column may be one that a rule or a SQL expression reads.
      const readsSpare = [
         "open_t",
         "joined",
         "narrow_ruled",
         "over_ruled",
         "uses_sql",
      ];
      expect(await refused()).toEqual([]);
      for (const [change, putBack] of [
         ["ALTER spare TYPE VARCHAR", "ALTER spare TYPE INTEGER"],
         ["DROP spare", "ADD spare INTEGER"],
      ]) {
         await lake.runSQL(`ALTER TABLE t ${change}`);
         await checkNow();
         expect(await refused()).toEqual(readsSpare);
         await lake.runSQL(`ALTER TABLE t ${putBack}`);
         await checkNow();
         expect(await refused()).toEqual([]);
      }
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      await checkNow();
      expect(await refused()).toEqual(Object.keys(all));
   });

   it("counts what a query uses of a source that no caller may query", async () => {
      const { contents } = pkg.getModel("m.malloy")!.getModelDef()!;
      const [t] = pkg
         .getInputContract()!
         .inputs.filter(({ handle }) => handle === "t");
      const readOf = async (isPublished: boolean) => {
         const reads = await readsOf(
            { query: contents.copied, contents },
            () => isPublished,
         );
         return asReadIn(reads)(t).columns.map(({ name }) => name);
      };
      expect(await readOf(true)).toEqual(["k", "spare"]);
      expect(await readOf(false)).toEqual(["k"]);
   });

   it("answers from a source over one that is not exported, whose column that nothing exported reads is dropped", async () => {
      await close();
      await open({
         "m.malloy": `source: audit is lake.table('t')
source: by_k is audit -> { group_by: k }`,
         "index.malloy": `import "m.malloy"
export { by_k }`,
      });
      const [t] = pkg
         .getInputContract()!
         .inputs.filter(({ handle }) => handle === "t");
      expect(t.columns.map(({ name }) => name)).toEqual(["k", "spare"]);
      hold();
      await lake.runSQL("ALTER TABLE t DROP spare");
      await checkNow();
      expect(await answer("by_k", "k", "index.malloy")).toEqual([{ k: 1 }]);
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      await checkNow();
      expect(await answer("by_k", "k", "index.malloy")).toBeInstanceOf(
         SourceRefusedError,
      );
   });

   it("waits for the check of what a query reads, though another column has changed", async () => {
      hold();
      await lake.runSQL("ALTER TABLE t ALTER spare TYPE VARCHAR");
      await checkNow();
      expect(await answer("narrow")).toEqual([{ k: 1 }]);
      // The place that it leads to now has not been read.
      movedAt = new Date();
      isDown = true;
      expect(await answer("narrow")).toBeInstanceOf(InputCheckPendingError);
      isDown = false;
      ahead += 10 * 60_000;
      expect(await answer("narrow")).toEqual([{ k: 1 }]);
   });

   it("checks a table no more often for a change that a query does not read", async () => {
      hold();
      const read = spyOn(lake, "runSQL");
      const checksIn = async (minutes: number) => {
         await checkNow();
         const before = read.mock.calls.length;
         for (let i = 0; i < minutes; i++) {
            ahead += 61_000;
            expect(await answer("narrow")).toEqual([{ k: 1 }]);
         }
         return read.mock.calls.length - before;
      };
      try {
         const well = await checksIn(5);
         await lake.runSQL("ALTER TABLE t ALTER spare TYPE VARCHAR");
         expect(await checksIn(5)).toBe(well);
      } finally {
         read.mockRestore();
      }
   });

   it("refuses an extract by what its own query reads, which its model does not say", async () => {
      hold();
      const sql = "SELECT 1";
      const reads = (table: string) =>
         extract("copied_other", undefined, {
            sql,
            inputs: [inputKey("lake", table)],
         });
      expect(await reads("t")).toBeUndefined();
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      expect(await reads("t")).toBeInstanceOf(SourceRefusedError);
      expect(await reads("u")).toBeUndefined();
      expect(await reads("in_no_contract")).toBeInstanceOf(SourceRefusedError);
      // What it reads is not known: a contract that should hold it has no check of it.
      const unknown = () => extract("copied_other", undefined, { sql });
      expect(await unknown()).toMatchObject({
         finding: { code: "load-extract-unchecked" },
      });
      delete pkg.getInputContract()!.holdsExtractInputs;
      expect(await unknown()).toBeInstanceOf(InputCheckPendingError);
   });

   it("only reports a break with `refuseOnDrift` off, except of a source with an access rule", async () => {
      hold();
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      setInputCheckModeForTests("observe");
      try {
         expect(await answer("open_t")).toEqual([{ k: 1 }]);
         expect(await build("summary")).toBeUndefined();
         expect(await answer("ruled")).toBeInstanceOf(SourceRefusedError);
      } finally {
         setInputCheckModeForTests(undefined);
      }
   });

   it("names no field where a joined source has an access rule", async () => {
      hold();
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      const refused = (await answer("joins_ruled", "j")) as SourceRefusedError;
      expect(refused).toBeInstanceOf(SourceRefusedError);
      expect(refused.finding).not.toHaveProperty("fields");
      expect(JSON.stringify(refused.finding)).not.toContain("Column k");
   });

   it("names no field of a source that has an access rule", async () => {
      hold();
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      const refused = (await answer("ruled")) as SourceRefusedError;
      expect(refused).toBeInstanceOf(SourceRefusedError);
      expect(refused.finding).not.toHaveProperty("fields");
      expect(JSON.stringify(refused.finding)).not.toContain("Column k");
   });

   it("names no source to its caller that is not listed for them, and does in the log", async () => {
      const refusals = async (unlisted: string) => {
         await close();
         await open({
            "base.malloy": MODEL.replaceAll("open_t", unlisted),
            "index.malloy": `##! experimental.sql_functions
import "base.malloy"
query: listed is ${unlisted} -> { select: k }
query: less is ${unlisted} -> { group_by: n is sql_number("5 -\${k}") }
export { other, listed, less }`,
         });
         hold();
         const ask = async (queryName: string, seesAll = false) => {
            const error = await pkg
               .getModel("index.malloy")!
               .runQuery(
                  unrecordedAudit(),
                  { queryName },
                  QueryPrivileges.of({ includeHiddenFilesAndSources: seesAll }),
               )
               .then(
                  () => undefined,
                  (thrown: unknown) => thrown,
               );
            if (!(error instanceof SourceRefusedError)) throw error;
            const { status, json } = internalErrorToHttpError(error);
            expect(status).toBe(409);
            return {
               finding: error.finding,
               answers: JSON.stringify([
                  json,
                  getMalloyErrorDetails("run", "shop", error),
                  errorDetailFields(error),
               ]),
            };
         };
         recordConnectionType(lake, "duckdb", {
            managed: true,
            schemas: managedSchemas(),
         });
         const warn = spyOn(logger, "warn");
         const sql = await ask("less");
         const logged = JSON.stringify(warn.mock.calls);
         warn.mockRestore();
         expect(logged).toContain(unlisted);
         await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
         return {
            sql,
            column: await ask("listed"),
            seen: await ask("listed", true),
         };
      };
      const one = await refusals("one_t");
      const { sql, column, seen } = await refusals("other_t");
      for (const { finding, answers } of [sql, column]) {
         expect(answers).not.toContain("other_t");
         expect(finding).not.toHaveProperty("location");
         expect(finding).not.toHaveProperty("fields");
         expect(finding.message).toContain("this query reads");
      }
      expect(sql.finding.id).toBe(one.sql.finding.id);
      expect(column.finding.id).toBe(one.column.finding.id);
      expect(seen.finding).toMatchObject({
         location: { sourceName: "other_t" },
         fields: [{ name: "k" }],
      });
      expect(seen.finding.message).toContain("source other_t reads");
   });

   it("says when its inputs were last checked, only once that is overdue", async () => {
      hold();
      const checkedAt = async () => {
         const { inputsCheckedAt } = await pkg
            .getModel("m.malloy")!
            .runQuery(unrecordedAudit(), {
               query: "run: open_t -> { group_by: k }",
               filterParams: {},
               givens: {},
               responseShape: "compact",
            });
         return inputsCheckedAt;
      };
      const before = Date.now();
      expect(await checkedAt()).toBeUndefined();
      isDown = true;
      ahead = 3 * 3_600_000;
      const told = Date.parse(String(await checkedAt()));
      expect(told).toBeGreaterThanOrEqual(before);
      expect(told).toBeLessThanOrEqual(Date.now());
   });

   it("lists how each input stands, and checks all of them on request", async () => {
      hold();
      const rows = () =>
         new Map(pkg.inputsAnswer().inputs?.map((row) => [row.handle, row]));
      expect(rows().get("t")).toMatchObject({ state: "waiting" });
      expect(rows().get("t")).not.toHaveProperty("verdict");
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      expect(await pkg.checkInputs()).toBe(true);
      expect(rows().get("t")).toMatchObject({
         state: "broken",
         verdict: "refused",
         columns: [{ name: "k", expected: "INTEGER", found: "VARCHAR" }],
      });
      expect(rows().get("u")).toMatchObject({
         state: "bound",
         verdict: "bound",
         reason: "runtime-default",
         overdue: false,
      });

      // Put back: healed, until the version is loaded again.
      await lake.runSQL("ALTER TABLE t ALTER k TYPE INTEGER");
      await pkg.checkInputs();
      const healed = { state: "bound", verdict: "bound", reason: "healed" };
      expect(rows().get("t")).toMatchObject(healed);
      await pkg.checkInputs();
      expect(rows().get("t")).toMatchObject(healed);
      hold();
      expect(rows().get("t")).toHaveProperty("reason", "runtime-default");
   });
});

it("sends an operator to the database for what a contract does not hold yet, and to a new version for what a whole one lacks", async () => {
   const says = async (contract: ContractStanding) => {
      const permits = new VersionPermits({
         checks: {
            permitToBuild: async () => ({
               refused: {
                  kind: "outside",
                  connectionName: "lake",
                  handle: "t",
               },
            }),
         },
         version: VERSION,
         environmentName: "env",
         judgedBy: () => ({ contract, hostOwned: false }),
         loadedAt: () => new Date(0),
         facts: () => [],
         isPublished: () => true,
         connectionOf: () => undefined,
         isStored: () => false,
      } as never);
      const query = { query: undefined, contents: {} } as never;
      const refusal = await permits.refusalToBuild(
         { built: query, written: query },
         { sourceName: "s", modelPath: "m.malloy" },
      );
      return (refusal as SourceRefusedError).finding;
   };
   const waits = await says("none");
   expect(waits.fixedBy).toBe("operator");
   expect(waits.why).toContain("once it can read it");
   expect(waits.why).not.toContain("new version");
   expect((await says("captured")).why).toContain("Publish a new version");
});

it("lists an input whose connection is another kind of database as refused, also where breaks are only reported", () => {
   const standing: InputStanding[] = ["moved", "gone"].map((handle) => ({
      connectionName: "lake",
      handle,
      state: "broken",
      overdue: false,
      ...(handle === "moved" && { refusesAlways: true }),
   }));
   const permits = new VersionPermits({
      checks: { standing: () => standing },
      version: VERSION,
      judgedBy: () => ({ contract: "captured", hostOwned: false }),
   } as never);
   const rows = () =>
      permits.withStanding(
         standing.map(({ connectionName, handle }) => ({
            connectionName,
            handle,
         })),
      );
   const verdicts = () => rows().map((row) => row.verdict);
   expect(verdicts()).toEqual(["refused", "refused"]);
   setInputCheckModeForTests("observe");
   try {
      expect(verdicts()).toEqual(["refused", undefined]);
   } finally {
      setInputCheckModeForTests(undefined);
   }
});
