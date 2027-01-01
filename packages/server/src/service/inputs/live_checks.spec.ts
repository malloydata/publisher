// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The checker over a real DuckDB: a permit asks for the check it needs, and
 * says what the table holds now.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { inputKey } from "../model/ir/column_reads";
import type { InputVerdict } from "./verdict";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { describeOutputTypes } from "../extracts/describe_extract";
import { connectionIdentity } from "../address/connection_identity";
import {
   CONTRACT_FORMAT_VERSION,
   type InputContract,
   type VersionContract,
} from "./contract";
import type { ConnectionSettings } from "./connection_fit";
import { LiveChecks } from "./live_checks";
import { InputObservations } from "./observations";

const VERSION = { environmentId: "e", packageName: "p", versionId: "1" };

let lake: DuckDBConnection;
let settings: ConnectionSettings | undefined;
let edits: number;
let checks: LiveChecks;
let opens: number;
/** By `edits`, what the connection said that it is once it was opened. */
let opened: Map<number, string>;
/** Opens the connection; a spec may hold it up or have it fail. */
let openLake: () => Promise<string>;
let checkedByAge: string[];
/** How far the clock is ahead. */
let aheadMs: number;

const MINUTE = 60_000;
const now = () => new Date(Date.now() + aheadMs);

beforeEach(async () => {
   lake = new DuckDBConnection("lake", ":memory:");
   await lake.runSQL(
      "CREATE OR REPLACE TABLE t AS SELECT 1::INTEGER AS k, 2 AS spare",
   );
   settings = {
      config: { name: "lake", type: "duckdb" } as ConnectionSettings["config"],
      editedAt: new Date(0),
   };
   edits = 0;
   opens = 0;
   opened = new Map();
   openLake = async () => "duckdb";
   aheadMs = 0;
   checkedByAge = ["duckdb"];
   checks = new LiveChecks({
      observations: await InputObservations.open({
         listInputObservations: async () => [],
         putInputObservations: async () => {},
      }),
      connections: () => ({
         edits: () => edits,
         settings: () => settings,
         openedDialect: () => opened.get(edits),
         open: async () => {
            opens += 1;
            // As a server does: an edit takes a config of its own.
            const at = edits;
            opened.set(at, await openLake());
            return lake as unknown as Connection;
         },
      }),
      describe: describeOutputTypes,
      intervalMs: () => 15 * MINUTE,
      get checkedByAge() {
         return checkedByAge;
      },
      clock: {
         now,
         after: (ms, then) => {
            const timer = setTimeout(then, ms);
            return () => clearTimeout(timer);
         },
      },
   });
});

afterEach(() => lake.close());

const tableT: InputContract = {
   connectionName: "lake",
   handle: "t",
   kind: "table",
   origin: "inferred",
   columns: [
      {
         name: "k",
         type: "number",
         numberKind: "integer",
         nativeType: "INTEGER",
      },
   ],
   schema: { type: "table", dialect: "duckdb", tablePath: "t", fields: [] },
};

const contract = (...inputs: InputContract[]): VersionContract => ({
   formatVersion: CONTRACT_FORMAT_VERSION,
   capturedAt: "2026-01-01T00:00:00.000Z",
   capturedBy: { publisher: "0.31.0" } as VersionContract["capturedBy"],
   inputs,
});

/** A query on a source over `path`. */
const over = (path: string) => ({
   query: {
      structRef: {
         type: "table",
         name: path,
         connection: "lake",
         tablePath: path,
         dialect: "duckdb",
         fields: [],
      },
      pipeline: [],
   },
   contents: {},
   givens: undefined,
});

const connectionOf = async () => lake as unknown as Connection;

const asked = (loadedAt: Date) => ({
   version: VERSION,
   loadedAt,
   facts: [],
   connectionOf,
   isStored: () => false,
});

const permit = (path = "t", loadedAt = now()) =>
   checks.permit({ ...asked(loadedAt), compiled: over(path), runs: true });

describe("LiveChecks", () => {
   it("waits while the version's contract is not held, and starts no check", async () => {
      expect(await permit()).toEqual({ waiting: true });
      expect(opens).toBe(0);
   });

   it("permits what still is as captured, and starts nothing when a contract is held", async () => {
      checks.hold(VERSION, contract(tableT));
      expect(opens).toBe(0);
      expect(await permit()).toHaveProperty("permit");
      expect(opens).toBeGreaterThan(0);
   });

   it("tells of a change from the check that finds it to the check that finds it undone, and looks up no reader else", async () => {
      const fields = [{ name: "k", type: "number" }];
      const schema = { ...(tableT.schema as object), fields };
      checks.hold(VERSION, contract({ ...tableT, schema }));
      let lookups = 0;
      const told = () =>
         checks
            .findings(VERSION, () => {
               lookups += 1;
               return ["s"];
            })
            .map(({ finding }) => finding.code);
      const checked = async (sql: string) => {
         await lake.runSQL(sql);
         await checks.check(VERSION, connectionOf);
      };
      await checked("ALTER TABLE t DROP spare");
      expect([told(), lookups]).toEqual([[], 0]);
      await checked("ALTER TABLE t ALTER k TYPE BIGINT");
      expect(told()).toEqual(["load-type-field-widened"]);
      await checked("ALTER TABLE t ALTER k TYPE VARCHAR");
      expect(told()).toEqual(["load-type-field-mismatch"]);
      lookups = 0;
      await checked("ALTER TABLE t ALTER k TYPE INTEGER");
      expect([told(), lookups]).toEqual([[], 0]);
   });

   it("refuses once a check finds the column changed, and permits once it is put back", async () => {
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      checks.hold(VERSION, contract(tableT));
      expect(await permit()).toMatchObject({
         refused: { kind: "input", finding: { kind: "columns" } },
      });
      await lake.runSQL("ALTER TABLE t ALTER k TYPE INTEGER");
      // A refused input is asked for again, once a minute at most.
      aheadMs = 2 * MINUTE;
      expect(await permit()).toHaveProperty("permit");
   });

   it("keeps what an earlier release refused so until a check has read it, and hides nothing of why", async () => {
      const verdict = {
         connectionName: "lake",
         handle: "t",
         verdict: "refused",
         reason: "refused",
         findings: [{ code: "load-table-missing", cause: "origin" }],
         at: "2026-01-01T00:00:00.000Z",
      } as unknown as InputVerdict;
      const refusedBefore = new Map([[inputKey("lake", "t"), verdict]]);
      checks.hold(VERSION, contract(tableT), { refusedBefore });
      expect(checks.standing(VERSION)).toMatchObject([{ state: "broken" }]);
      checkedByAge = [];
      expect(await permit()).toMatchObject({
         refused: {
            kind: "input",
            finding: { kind: "refused_before", code: "load-table-missing" },
         },
      });
      await checks.check(VERSION, connectionOf);
      expect(await permit()).toHaveProperty("permit");
   });

   it("keeps no query waiting on a database whose checks were not measured", async () => {
      checkedByAge = [];
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      checks.hold(VERSION, contract(tableT));
      const loadedAt = now();
      expect(await permit("t", loadedAt)).toHaveProperty("permit");
      // The check that ran beside it counts for the next one.
      let next = await permit("t", loadedAt);
      for (let tries = 0; tries < 100 && !("refused" in next); tries++) {
         await Bun.sleep(10);
         next = await permit("t", loadedAt);
      }
      expect(next).toHaveProperty("refused");
   });

   it("checks again for each step of a build, however fresh the last check", async () => {
      checks.hold(VERSION, contract(tableT));
      const build = () =>
         checks.permitToBuild({
            ...asked(now()),
            forms: { built: over("t"), written: over("t") },
         });
      expect(await permit()).toHaveProperty("permit");
      expect(await build()).toHaveProperty("permit");
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      // A query's check is still fresh; a build's never is.
      expect(await permit()).toHaveProperty("permit");
      expect(await build()).toHaveProperty("refused");
   });

   it("says how each input stands, and checks them all on request", async () => {
      expect(checks.standing(VERSION)).toBeUndefined();
      expect(await checks.check(VERSION, connectionOf)).toBeUndefined();
      checks.hold(VERSION, contract(tableT));
      const never = {
         connectionName: "lake",
         handle: "t",
         state: "waiting" as const,
         overdue: false,
      };
      expect(checks.standing(VERSION)).toEqual([never]);
      expect(opens).toBe(0);
      const checkedAt = expect.any(String);
      expect(await checks.check(VERSION, connectionOf)).toEqual([
         { ...never, state: "bound", checkedAt },
      ]);
      await lake.runSQL("ALTER TABLE t ALTER k TYPE VARCHAR");
      expect(await checks.check(VERSION, connectionOf)).toEqual([
         {
            ...never,
            state: "broken",
            checkedAt,
            changedAt: checkedAt,
            columns: [{ name: "k", expected: "INTEGER", found: "VARCHAR" }],
         },
      ]);
      aheadMs = 61 * MINUTE;
      expect(checks.standing(VERSION)).toMatchObject([{ overdue: true }]);
   });

   it("tells of a declared number that is read less exactly, by what a query's check read", async () => {
      await lake.runSQL(
         "CREATE TABLE wide AS SELECT 1::BIGINT AS id, 1::DECIMAL(38,2) AS amount, 1::INTEGER AS small",
      );
      const typed: InputContract = {
         connectionName: "lake",
         handle: "wide",
         kind: "virtual",
         origin: "declared",
         columns: ["id", "amount", "small"].map((name) => ({
            name,
            type: "number",
         })),
         schema: { type: "virtual", dialect: "duckdb", fields: [] },
      };
      checks.hold(VERSION, contract(typed));
      const told = () => checks.findings(VERSION, () => ["s"]);
      expect(told()).toEqual([]);
      await checks.check(VERSION, connectionOf);
      const opened = opens;
      expect(told()).toMatchObject([
         {
            finding: {
               code: "load-type-field-precision",
               severity: "warn",
               detail: { tableColumns: ["amount", "id"] },
            },
         },
      ]);
      expect(opens).toBe(opened);
   });

   it("counts what a capture read as a check: the first query waits for none", async () => {
      checks.hold(VERSION, contract(tableT));
      await checks.recordReadings("e", [
         {
            input: {
               connectionName: "lake",
               kind: "table",
               asked: "t",
               columns: [{ name: "k", nativeType: "INTEGER" }],
            },
            reading: { columns: [{ name: "k", nativeType: "INTEGER" }] },
            startedAt: now(),
            identity: connectionIdentity(settings!.config),
         },
      ]);
      expect(checks.standing(VERSION)).toMatchObject([{ state: "bound" }]);
      expect(await permit("t", new Date(0))).toHaveProperty("permit");
      expect(opens).toBe(0);
   });

   it("refuses a relation the contract does not hold", async () => {
      checks.hold(VERSION, contract(tableT));
      expect(await permit("other")).toMatchObject({
         refused: { kind: "outside", handle: "other" },
      });
   });

   it("refuses every read through a connection that was removed", async () => {
      checks.hold(VERSION, contract(tableT));
      settings = undefined;
      expect(await permit()).toMatchObject({
         refused: { finding: { kind: "connection_removed" } },
      });
   });

   it("waits for a connection that does not open, and refuses SQL on one that was removed", async () => {
      checks.hold(VERSION, contract(tableT));
      const ask = () =>
         checks.permit({
            ...asked(now()),
            facts: [
               {
                  connection: "lake",
                  what: "A .sql() source",
                  sql: "SELECT 1",
                  definitions: [],
                  reads: [],
               },
            ],
            connectionOf: async () => {
               throw new Error("It is down.");
            },
            compiled: over("t"),
            runs: true,
         });
      expect(await ask()).toEqual({ waiting: true, unread: "input" });
      settings = undefined;
      expect(await ask()).toMatchObject({ refused: { kind: "sql" } });
   });

   it("learns a proxy's dialect from its first open, and calls it no change", async () => {
      settings = {
         config: {
            name: "lake",
            type: "publisher",
         } as ConnectionSettings["config"],
         editedAt: new Date(0),
      };
      checks.hold(VERSION, contract(tableT));
      expect(await permit()).toHaveProperty("permit");
   });

   it("waits again once the version is released", async () => {
      checks.hold(VERSION, contract(tableT));
      await permit();
      checks.release(VERSION);
      expect(await permit()).toEqual({ waiting: true });
   });
});

describe("a name that leads to another table", () => {
   const onProject = (defaultProjectId?: string) => {
      edits += 1;
      settings = {
         config: {
            name: "lake",
            type: "bigquery",
            bigqueryConnection: { defaultProjectId },
         } as ConnectionSettings["config"],
         editedAt: new Date(0),
      };
   };
   const input: InputContract = {
      ...tableT,
      handle: "p.d.t",
      schema: {
         type: "table",
         dialect: "standardsql",
         tablePath: "p.d.t",
         fields: [],
      },
   };
   const compiledFor = {
      readAt: [{ connection: "lake", asked: "d.t", held: "p.d.t" }],
      dialects: [{ name: "lake", dialect: "standardsql" }],
   };
   const LED = {
      refused: {
         kind: "input",
         finding: {
            kind: "resolves_elsewhere",
            asked: "d.t",
            held: "p.d.t",
            now: "q.d.t",
         },
      },
   };
   const read = async () =>
      checks.recordReadings("e", [
         {
            input: {
               connectionName: "lake",
               kind: "table",
               asked: "p.d.t",
               columns: [{ name: "k", nativeType: "INTEGER" }],
            },
            reading: { columns: [{ name: "k", nativeType: "INTEGER" }] },
            startedAt: now(),
            identity: connectionIdentity(settings!.config),
         },
      ]);
   const query = {
      compiled: over("p.d.t"),
      runs: true,
      reportsBreaks: true,
   };

   beforeEach(async () => {
      onProject("p");
      checks.hold(VERSION, contract(input), { compiledFor });
      await read();
   });

   it("refuses a query and a step of a build, also where a broken input is only reported, until it is set back", async () => {
      const ask = () => checks.permit({ ...asked(new Date(0)), ...query });
      expect(await ask()).toHaveProperty("permit");
      onProject("q");
      expect(await ask()).toMatchObject(LED);
      expect(
         await checks.permitToBuild({
            ...asked(now()),
            reportsBreaks: true,
            forms: { built: over("p.d.t"), written: over("p.d.t") },
         }),
      ).toMatchObject(LED);
      expect(checks.standing(VERSION)).toMatchObject([
         { state: "broken", refusesAlways: true },
      ]);
      expect(
         checks.findings(VERSION, () => ["s"]).map(({ finding }) => finding),
      ).toMatchObject([{ code: "load-table-resolves-elsewhere" }]);
      onProject("p");
      expect(await ask()).toHaveProperty("permit");
      expect(checks.standing(VERSION)).toMatchObject([
         { state: "bound", healed: true },
      ]);
      // The settings alone say it.
      expect(opens).toBe(0);
   });

   it("refuses it also as a table that Publisher built, and one that the contract holds no more", async () => {
      onProject("q");
      const ask = () =>
         checks.permit({ ...asked(now()), ...query, isStored: () => true });
      expect(await ask()).toMatchObject(LED);
      checks.hold(VERSION, contract(), { compiledFor });
      expect(await ask()).toMatchObject(LED);
   });

   it("refuses by an edit that is made while the query waits", async () => {
      const { compiled } = query;
      const facts = [
         {
            connection: "lake",
            what: "A .sql() source",
            sql: "SELECT 1",
            definitions: [],
            reads: [],
         },
      ];
      const answer = checks.permit({
         ...asked(now()),
         facts,
         compiled,
         runs: true,
         connectionOf: async () => {
            onProject("q");
            return lake as unknown as Connection;
         },
      });
      expect(await answer).toMatchObject(LED);
   });

   it("refuses nothing where the settings cannot say: the columns are read again", async () => {
      onProject();
      expect(checks.standing(VERSION)).toMatchObject([{ state: "waiting" }]);
      await read();
      expect(
         await checks.permit({ ...asked(new Date(0)), ...query }),
      ).toHaveProperty("permit");
   });

   it("forgets it when the version is released", async () => {
      onProject("q");
      checks.release(VERSION);
      checks.hold(VERSION, contract(input));
      await read();
      expect(checks.standing(VERSION)).toMatchObject([{ state: "bound" }]);
   });
});

describe("a connection that is another kind of database", () => {
   const connect = (type: string) => {
      edits += 1;
      settings = {
         config: { name: "lake", type } as ConnectionSettings["config"],
         editedAt: new Date(0),
      };
   };
   const compiledFor = {
      readAt: [{ connection: "lake", asked: "t", held: "t" }],
      dialects: [{ name: "lake", dialect: "duckdb" }],
   };
   const OTHER = {
      refused: {
         kind: "input",
         finding: {
            kind: "dialect_changed",
            expected: "duckdb",
            found: "postgres",
         },
      },
   };
   const WAITING = { waiting: true as const, unread: "input" as const };
   const ask = (more: Partial<Parameters<LiveChecks["permit"]>[0]> = {}) =>
      checks.permit({
         ...asked(new Date(0)),
         compiled: over("t"),
         runs: true,
         reportsBreaks: true,
         ...more,
      });

   beforeEach(async () => {
      checks.hold(VERSION, contract(tableT), { compiledFor });
      expect(await ask()).toHaveProperty("permit");
      opens = 0;
   });

   /** A contract that was captured again since. */
   const replaced = {
      ...tableT,
      schema: { ...(tableT.schema as object), dialect: "postgres" },
   };

   it("refuses a query, a stored table and a step of a build, also where a broken input is only reported, until it is set back", async () => {
      connect("postgres");
      expect(await ask()).toMatchObject(OTHER);
      expect(await ask({ isStored: () => true })).toMatchObject(OTHER);
      expect(await ask({ runs: false })).toMatchObject(OTHER);
      expect(
         await checks.permitToBuild({
            ...asked(now()),
            reportsBreaks: true,
            forms: { built: over("t"), written: over("t") },
         }),
      ).toMatchObject(OTHER);
      expect(checks.standing(VERSION)).toMatchObject([
         { state: "broken", refusesAlways: true },
      ]);
      expect(
         checks.findings(VERSION, () => ["s"]).map(({ finding }) => finding),
      ).toMatchObject([{ code: "load-table-unreadable" }]);
      connect("duckdb");
      expect(await ask()).toHaveProperty("permit");
      expect(opens).toBe(0);
   });

   it("goes by what the version was compiled for, whatever its contract says now", async () => {
      checks.hold(VERSION, contract(replaced), { compiledFor });
      connect("postgres");
      expect(await ask()).toMatchObject(OTHER);
   });

   it("refuses an extract that writes there and reads nothing of it", async () => {
      checks.hold(VERSION, contract(), {
         compiledFor: { readAt: [], dialects: compiledFor.dialects },
      });
      connect("postgres");
      const none = { query: undefined, contents: {}, givens: undefined };
      const write = (connectionName: string) =>
         checks.permitToBuild({
            ...asked(now()),
            forms: { built: none, written: none },
            writesTo: { connectionName, table: `${connectionName}.copy` },
         });
      expect(await write("lake")).toMatchObject(OTHER);
      expect(await write("other")).toHaveProperty("permit");
   });

   it("is opened once for all that ask, where only that tells its kind", async () => {
      connect("publisher");
      openLake = async () => {
         await Bun.sleep(20);
         return "postgres";
      };
      for (const answer of await Promise.all([ask(), ask(), ask()])) {
         expect(answer).toMatchObject(OTHER);
      }
      expect(await ask()).toMatchObject(OTHER);
      expect(opens).toBe(1);
   });

   it("lets SQL be shown that is sent nowhere, and waits for no connection to open", async () => {
      connect("publisher");
      openLake = () => new Promise(() => {});
      const started = Date.now();
      expect(await ask({ runs: false })).toHaveProperty("permit");
      expect(Date.now() - started).toBeLessThan(1_000);
   });

   it("holds up no query again for a while after it failed to open", async () => {
      connect("publisher");
      openLake = async () => {
         throw new Error("It is down.");
      };
      expect(await Promise.all([ask(), ask()])).toEqual([WAITING, WAITING]);
      expect(await ask()).toEqual(WAITING);
      expect(opens).toBe(1);
      openLake = async () => "duckdb";
      aheadMs = MINUTE;
      expect(await ask()).toHaveProperty("permit");
   });

   it("is opened at once after an edit, where it failed to open before", async () => {
      connect("publisher");
      openLake = async () => {
         throw new Error("It is down.");
      };
      expect(await ask()).toEqual(WAITING);
      openLake = async () => "duckdb";
      connect("publisher");
      expect(await ask()).toHaveProperty("permit");
   });

   it("holds up the queries once where it never opens, and tries again later", async () => {
      connect("publisher");
      openLake = () => new Promise(() => {});
      const first = ask();
      // The wait of a query is of the opening, so one that comes late waits for the rest.
      aheadMs = 5_000;
      const started = Date.now();
      expect(await ask()).toEqual(WAITING);
      expect(Date.now() - started).toBeLessThan(1_000);
      expect(opens).toBe(1);
      expect(await first).toEqual(WAITING);
      openLake = async () => "duckdb";
      aheadMs = MINUTE;
      expect(await ask()).toHaveProperty("permit");
      expect(opens).toBeGreaterThan(1);
   }, 20_000);

   it("is asked again after an edit and an edit back", async () => {
      connect("publisher");
      openLake = async () => "postgres";
      expect(await ask()).toMatchObject(OTHER);
      connect("duckdb");
      expect(await ask()).toHaveProperty("permit");
      connect("publisher");
      const before = opens;
      expect(await ask()).toMatchObject(OTHER);
      expect(opens).toBe(before + 1);
      // Its remote may have become the right kind meanwhile.
      openLake = async () => "duckdb";
      connect("publisher");
      expect(await ask()).toHaveProperty("permit");
   });

   it("is compared also for a copy that is released while the query waits", async () => {
      checks.hold(VERSION, contract(replaced), { compiledFor });
      connect("publisher");
      openLake = async () => {
         checks.release(VERSION);
         return "postgres";
      };
      expect(await ask()).toMatchObject(OTHER);
   });

   it("is not told by an opening from before an edit", async () => {
      connect("publisher");
      const gate = Promise.withResolvers<string>();
      openLake = () => gate.promise;
      const inFlight = ask();
      await Bun.sleep(5);
      openLake = async () => "duckdb";
      connect("publisher");
      gate.resolve("postgres");
      expect(await inFlight).toEqual(WAITING);
      expect(await ask()).toHaveProperty("permit");
      connect("postgres");
      expect(await ask()).toMatchObject(OTHER);
   });
});

describe("the package's own files", () => {
   const OLD = { publisher: "0.29.0" } as VersionContract["capturedBy"];
   const own: InputContract = { ...tableT, connectionName: "duckdb" };
   const ask = async () => {
      const { query, ...rest } = over("t");
      const answer = await checks.permit({
         ...asked(now()),
         compiled: {
            ...rest,
            query: {
               ...query,
               structRef: { ...query.structRef, connection: "duckdb" },
            },
         },
         runs: true,
      });
      return Object.keys(answer);
   };

   it("are checked by their first query where DuckDB 1.x captured the contract", async () => {
      checks.hold(VERSION, { ...contract(own), capturedBy: OLD });
      expect(checks.standing(VERSION)).toMatchObject([{ state: "waiting" }]);
      expect(await ask()).toEqual(["permit"]);
      expect(checks.standing(VERSION)).toMatchObject([{ state: "bound" }]);
      expect(opens).toBe(0);
   });

   it("refuse where this DuckDB reads a column as another type, unless it captured the contract", async () => {
      await lake.runSQL("CREATE OR REPLACE TABLE t AS SELECT 'x' AS k");
      checks.hold(VERSION, contract(own));
      expect(await ask()).toEqual(["permit"]);
      checks.hold(VERSION, { ...contract(own), capturedBy: OLD });
      expect(await ask()).toEqual(["refused"]);
      expect(checks.standing(VERSION)).toMatchObject([
         { state: "broken", columns: [{ name: "k" }] },
      ]);
   });
});
