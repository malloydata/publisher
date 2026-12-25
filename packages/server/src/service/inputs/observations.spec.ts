// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { InputObservationStore } from "../../storage/DatabaseInterface";
import { logger } from "../../logger";
import { describeOutputTypes } from "../extracts/describe_extract";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../../test_helpers/temp_storage";
import type { InputContract } from "./contract";
import { judge } from "./judge";
import { InputObservations } from "./observations";
import { nativeTypes, readInputs, type Reading } from "./read_inputs";

const ORDERS = { kind: "table", asked: "sales.orders" } as const;
const ID = [{ name: "id", nativeType: "INTEGER" }];
const TWO = [{ name: "at", nativeType: "DATE" }, ...ID];
const UNFINISHED: Reading = { notFinished: "timed out" };
const GONE: Reading = { gone: true };

let storage: TempStorage;
let observations: InputObservations;
const restart = async () => {
   observations = await InputObservations.open(
      storage.repo as InputObservationStore,
   );
};
beforeEach(async () => {
   storage = await openTempStorage("input-observations-", {
      id: "e",
      name: "e",
   });
   await restart();
});
afterEach(() => disposeTempStorage(storage));

const at = (minute: number) => new Date(Date.UTC(2026, 0, 1, 0, minute));
const record = (
   minute: number,
   reading: Reading,
   over: {
      value?: string;
      lasting?: boolean;
      readerVersion?: number;
      input?: { kind: "table" | "sql"; asked: string };
      environment?: string;
   } = {},
) =>
   observations.record(
      over.environment ?? "e",
      "db",
      {
         startedAt: at(minute),
         identity: { value: over.value ?? "a", lasting: over.lasting ?? true },
         readerVersion: over.readerVersion ?? 1,
      },
      [{ input: over.input ?? ORDERS, reading }],
   );
const seen = (input: Parameters<InputObservations["seen"]>[2] = ORDERS) =>
   observations.seen("e", "db", input);
const rows = () => storage.db.all("SELECT * FROM input_observations");

describe("InputObservations", () => {
   it("keeps over a restart what each check found", async () => {
      for (const [reading, columns] of [
         [{ columns: [...TWO].reverse() }, TWO],
         [GONE, undefined],
      ] as const) {
         await record(1, reading as Reading);
         const before = seen();
         expect(before).toMatchObject({ lastAttempt: at(1), checkedAt: at(1) });
         expect(before?.columns).toEqual(columns);
         await restart();
         expect(seen()).toEqual(before);
      }
   });

   it("changes only the last attempt when a check did not finish", async () => {
      await record(1, { columns: ID });
      const before = seen();
      for (const [minute, reading, unfinished] of [
         [2, UNFINISHED, "timed out"],
         [3, { notFinished: "no session free" }, "no session free"],
      ] as const) {
         await record(minute, reading);
         const lastAttempt = at(minute);
         expect(seen()).toEqual({ ...before!, lastAttempt, unfinished });
      }
      // The reason is not stored.
      await restart();
      expect(seen()).toEqual({ ...before!, lastAttempt: at(3) });
      await record(4, UNFINISHED);
      await record(5, { columns: ID });
      expect(seen()).not.toHaveProperty("unfinished");
   });

   it("goes from the store with its connection, and with no other", async () => {
      const connection = await storage.repo.createConnection({
         environmentId: "e",
         name: "db",
         type: "duckdb",
         config: { name: "db", type: "duckdb" },
      });
      await record(1, { columns: ID });
      await observations.record(
         "e",
         "other",
         {
            startedAt: at(1),
            identity: { value: "a", lasting: true },
            readerVersion: 1,
         },
         [{ input: ORDERS, reading: { columns: ID } }],
      );
      await storage.repo.deleteConnection(connection.id);
      expect(await rows()).toMatchObject([{ connection_name: "other" }]);
   });

   it("says when what it finds changed, and nothing before it has", async () => {
      const changed: (number | undefined)[] = [];
      for (const [minute, reading] of [
         [1, { columns: ID }],
         [2, { columns: ID }],
         [3, { columns: TWO }],
         [4, UNFINISHED],
         [5, { columns: [...TWO].reverse() }],
         [6, GONE],
         [7, { columns: TWO }],
      ] as [number, Reading][]) {
         await record(minute, reading);
         changed.push(seen()?.changedAt?.getUTCMinutes());
      }
      expect(changed).toEqual([undefined, undefined, 3, 3, 3, 6, 7]);
   });

   it("puts Malloy's types over none of the database's own", async () => {
      const malloy = [{ name: "id", type: "number" }];
      await record(1, { columns: malloy });
      await restart();
      expect(seen()?.columns).toEqual(malloy);
      await record(2, { columns: ID });
      expect(seen()).toMatchObject({ checkedAt: at(2), columns: ID });
      expect(seen()?.changedAt).toBeUndefined();
      await record(3, { columns: malloy });
      expect(seen()).toMatchObject({
         checkedAt: at(2),
         lastAttempt: at(3),
         columns: [{ ...malloy[0], ...ID[0] }],
         unfinished: expect.any(String),
      });
      expect(seen()?.changedAt).toBeUndefined();
      await record(4, GONE);
      await record(5, { columns: malloy });
      expect(seen()).toMatchObject({ columns: malloy, changedAt: at(5) });
   });

   it("shows by Malloy's types a change after the login lost the catalog", async () => {
      const input: InputContract = {
         connectionName: "db",
         handle: "orders",
         kind: "table",
         origin: "inferred",
         columns: [
            { ...ID[0], type: "number", numberKind: "integer" },
            { ...TWO[0], type: "date" },
         ],
         schema: { dialect: "duckdb" },
      };
      const now = { identity: "a", dialect: "duckdb", readerVersion: 1 };
      const id = { name: "id", type: "number", numberKind: "integer" } as const;
      const day = { name: "at", type: "date" };
      await record(1, { columns: TWO });
      await record(2, { columns: [id, day] });
      expect(judge(input, seen(), now).state).toBe("bound");
      await record(3, { columns: [{ name: "id", type: "string" }] });
      await restart();
      expect(seen()?.changedAt).toEqual(at(3));
      expect(judge(input, seen(), now)).toEqual({
         state: "broken",
         finding: {
            kind: "columns",
            columns: [
               { name: "id", expected: "integer", found: "string" },
               { name: "at", expected: "DATE" },
            ],
         },
      });
      // And what the database itself said last still counts.
      await record(4, { columns: [{ name: "id", nativeType: "DATE" }] });
      await record(5, { columns: [id, day] });
      expect(judge(input, seen(), now)).toMatchObject({
         finding: { columns: [{ expected: "INTEGER", found: "DATE" }] },
      });
   });

   it("keeps a column that the catalog hides until Malloy's read lacks it", async () => {
      const inputOf = (...names: string[]): InputContract => ({
         connectionName: "db",
         handle: "orders",
         kind: "table",
         origin: "inferred",
         columns: names.map((name) =>
            name === "id"
               ? { ...ID[0], type: "number" }
               : { name, type: "string" },
         ),
         schema: { dialect: "duckdb" },
      });
      const now = { identity: "a", dialect: "duckdb", readerVersion: 1 };
      const states = () =>
         [inputOf("id"), inputOf("id", "hidden")].map(
            (input) => judge(input, seen(), now).state,
         );
      const both = { ...ID[0], type: "number" };
      const hidden = { name: "hidden", type: "string" };
      // The version that does not read it checks first.
      await record(1, { columns: ID });
      expect(states()).toEqual(["bound", "waiting"]);
      await record(2, { columns: [both, hidden] });
      expect(states()).toEqual(["bound", "bound"]);
      expect(seen()?.unfinished).toBeUndefined();
      // The catalog alone says nothing of it, so that check is no whole one.
      await record(3, { columns: ID, unread: "late" });
      expect(seen()).toMatchObject({
         checkedAt: at(2),
         lastAttempt: at(3),
         columns: [hidden, ID[0]],
         unfinished: expect.any(String),
      });
      await restart();
      expect(states()).toEqual(["bound", "bound"]);
      // A column added since, which that check could not see.
      expect(judge(inputOf("id", "added"), seen(), now)).toEqual({
         state: "waiting",
         notLookedFor: true,
      });
      await record(4, { columns: [both] });
      expect(seen()).toMatchObject({ checkedAt: at(4), changedAt: at(4) });
      expect(states()).toEqual(["bound", "broken"]);
      // One that no check looks for any more is let go, and is no change.
      await record(5, { columns: [both, hidden] });
      await record(6, { columns: ID });
      expect(seen()).toMatchObject({
         checkedAt: at(6),
         changedAt: at(5),
         columns: ID,
      });
      expect(seen()?.unfinished).toBeUndefined();
      expect(states()).toEqual(["bound", "waiting"]);
      // One that the catalog did list is gone once Malloy's read lacks it too.
      await record(7, { columns: TWO });
      await record(8, { columns: ID, unread: "late" });
      expect(seen()).toMatchObject({ checkedAt: at(7), columns: TWO });
      await record(9, { columns: [both] });
      expect(seen()).toMatchObject({
         checkedAt: at(9),
         changedAt: at(9),
         columns: [both],
      });
   });

   it("keeps a changed column broken once the catalog hides it", async () => {
      const input: InputContract = {
         connectionName: "db",
         handle: "orders",
         kind: "table",
         origin: "inferred",
         columns: [
            { ...ID[0], type: "number" },
            { name: "tags", type: "array", nativeType: "integer[]" },
         ],
         schema: { dialect: "postgres" },
      };
      const now = { identity: "a", dialect: "postgres", readerVersion: 1 };
      const tags = { name: "tags", nativeType: "text[]" };
      await record(1, { columns: [...ID, tags] });
      expect(judge(input, seen(), now).state).toBe("broken");
      const both = { ...ID[0], type: "number" };
      const byMalloy = { name: "tags", type: "array" };
      for (const minute of [2, 3]) {
         await record(minute, { columns: [both, byMalloy] });
         expect(judge(input, seen(), now).state).toBe("broken");
         expect(seen()).toMatchObject({
            checkedAt: at(1),
            lastAttempt: at(minute),
            unfinished: expect.any(String),
            columns: [both, { ...tags, type: "array" }],
         });
      }
      // Nor does a check in which Malloy's read failed forget it.
      await record(4, { columns: ID, unread: "late" });
      expect(judge(input, seen(), now).state).toBe("broken");
      await record(5, { columns: [both, byMalloy] });
      expect(judge(input, seen(), now).state).toBe("broken");
      // The catalog lists it again, and it was put right.
      const right = { name: "tags", nativeType: "integer[]" };
      await record(6, { columns: [...ID, right] });
      expect(judge(input, seen(), now).state).toBe("bound");
      expect(seen()?.unfinished).toBeUndefined();
   });

   it("lets go of a native type once Malloy sees the column change", async () => {
      const number = { name: "id", type: "number" };
      await record(1, { columns: [{ name: "id", nativeType: "DATE" }] });
      await record(2, { columns: [{ name: "id", type: "date" }] });
      expect(seen()?.columns).toEqual([
         { name: "id", nativeType: "DATE", type: "date" },
      ]);
      await record(3, { columns: [number] });
      expect(seen()).toMatchObject({ columns: [number], changedAt: at(3) });
      expect(seen()?.columns?.[0]).not.toHaveProperty("nativeType");
   });

   it("logs once that an input is checked by Malloy's types, with no credential", async () => {
      const warn = spyOn(logger, "warn");
      try {
         const input = {
            kind: "table",
            asked: "https://h/f.csv?X-Amz-Signature=SEAL",
         } as const;
         const columns = [{ name: "id", type: "number" }];
         const unread = "no right: https://h/f?X-Amz-Signature=SEAL";
         const begins = async (from: number) => {
            await record(from, { columns: ID }, { input });
            expect(warn).not.toHaveBeenCalled();
            await record(from + 1, { columns, unread }, { input });
            await record(from + 2, { columns, unread }, { input });
            expect(warn).toHaveBeenCalledTimes(1);
            const [, said] = warn.mock.calls[0] as unknown as [string, object];
            expect(said).toMatchObject({
               connectionName: "db",
               table: expect.stringContaining("https://h/f.csv"),
               reason: expect.stringContaining("no right"),
            });
            expect(JSON.stringify(said)).not.toContain("SEAL");
            warn.mockClear();
         };
         await begins(1);
         // And again after the catalog was back.
         await begins(4);
      } finally {
         warn.mockRestore();
      }
   });

   it("does not lose to its catalog a table that no catalog listed", async () => {
      const byCatalog: Reading = {
         gone: true,
         byCatalogOnly: { malloyAnswered: false },
      };
      const malloy = [{ name: "id", type: "number" }];
      await record(0, byCatalog);
      expect(seen()).toMatchObject({ unfinished: expect.any(String) });
      expect(seen()?.checkedAt).toBeUndefined();
      await record(1, { columns: malloy });
      await record(2, byCatalog);
      expect(seen()).toMatchObject({
         checkedAt: at(1),
         lastAttempt: at(2),
         columns: malloy,
         unfinished: expect.any(String),
      });
      // One that its catalog did list, and no longer does, is as Malloy reads it.
      await record(3, { columns: TWO });
      await record(4, { columns: malloy, notInCatalog: true });
      expect(seen()).toMatchObject({ checkedAt: at(4), columns: malloy });
      // Or gone.
      await record(5, { columns: ID });
      await record(6, byCatalog);
      expect(seen()?.checkedAt).toEqual(at(6));
      expect(seen()?.columns).toBeUndefined();
      await record(7, byCatalog);
      expect(seen()?.checkedAt).toEqual(at(7));
   });

   it("believes the catalog at first when Malloy's read was refused too", async () => {
      await record(1, { gone: true, byCatalogOnly: { malloyAnswered: true } });
      expect(seen()?.checkedAt).toEqual(at(1));
      expect(seen()?.columns).toBeUndefined();
   });

   it("begins again under another identity or reader", async () => {
      for (const over of [{ value: "b" }, { readerVersion: 2 }]) {
         await record(1, { columns: ID });
         await record(2, UNFINISHED, over);
         expect(seen()?.checkedAt).toBeUndefined();
         await record(3, { columns: TWO }, over);
         expect(seen()?.changedAt).toBeUndefined();
         await record(4, { columns: ID });
         await storage.db.run("DELETE FROM input_observations");
         await restart();
      }
   });

   it("judges nothing by an observation of the place a connection had before", async () => {
      await record(1, { columns: ID });
      const input: InputContract = {
         connectionName: "db",
         handle: "orders",
         kind: "table",
         origin: "inferred",
         columns: [{ ...ID[0], type: "number" }],
         schema: { dialect: "duckdb" },
      };
      const now = { identity: "a", dialect: "duckdb", readerVersion: 1 };
      const state = (identity: string) =>
         judge(input, seen(), { ...now, identity }).state;
      expect([state("a"), state("another place")]).toEqual([
         "bound",
         "waiting",
      ]);
   });

   it("refuses a package's own duckdb, whose name every package shares", async () => {
      const table = { connectionName: "duckdb", ...ORDERS, asked: "orders" };
      const columnsRead: string[][] = [];
      for (const ddl of ["(id INTEGER)", "(day DATE)"]) {
         const own = new DuckDBConnection("duckdb", ":memory:");
         try {
            await own.runSQL(`CREATE OR REPLACE TABLE orders ${ddl}`);
            const types = nativeTypes(async () => own, describeOutputTypes);
            const [reading] = await readInputs(types, [table], 0);
            if (!("columns" in reading))
               throw new Error(JSON.stringify(reading));
            columnsRead.push(reading.columns.map(({ name }) => name));
            const check = {
               startedAt: at(1),
               identity: { value: "a", lasting: true },
               readerVersion: 1,
            };
            await expect(
               observations.record("e", "duckdb", check, [
                  { input: table, reading },
               ]),
            ).rejects.toThrow("a package's own");
         } finally {
            await own.close();
         }
      }
      expect(columnsRead).toEqual([["id"], ["day"]]);
      expect(() => observations.seen("e", "duckdb", table)).toThrow(
         "a package's own",
      );
      expect(await rows()).toEqual([]);
   });

   it("ignores a check older than what it holds", async () => {
      await record(2, { columns: ID });
      await record(1, GONE);
      expect(seen()?.columns).toEqual(ID);
   });

   it("writes no row for what is never checked again, nor for an environment that is gone", async () => {
      await record(1, { notRechecked: true });
      expect(seen()).toBeUndefined();
      await record(1, { columns: ID }, { environment: "deleted" });
      expect(await rows()).toEqual([]);
   });

   it("keeps in memory alone what belongs to an identity that does not last", async () => {
      await record(1, { columns: ID }, { lasting: false });
      expect(seen()?.columns).toEqual(ID);
      expect(await rows()).toEqual([]);
   });

   it("stores no credential that the redactor finds: not of a path, a text or a column's name, nor a digest of one", async () => {
      const signed = "https://b.s3.amazonaws.com/x?X-Amz-Signature=SEAL";
      for (const input of [
         { kind: "table", asked: signed },
         { kind: "sql", asked: `SELECT * FROM '${signed}'` },
         { kind: "sql", asked: "SELECT * FROM f(token = 'SEAL')" },
      ] as const) {
         await record(1, { columns: ID }, { input });
         expect(seen(input)?.columns).toEqual(ID);
      }
      expect(await rows()).toEqual([]);

      const named = { kind: "sql", asked: "SELECT f()" } as const;
      const columns = [{ name: `read('${signed}')`, nativeType: "VARCHAR" }];
      await record(1, { columns }, { input: named });
      expect(seen(named)?.columns).toEqual(columns);
      expect(await rows()).toMatchObject([
         { checked_at: null, observed_schema: null },
      ]);
      expect(JSON.stringify(await rows())).not.toContain("SEAL");
   });

   it("starts without a row that it cannot read", async () => {
      await record(1, { columns: ID });
      await storage.db.run(
         "UPDATE input_observations SET observed_schema = '['",
      );
      await restart();
      expect(seen()).toBeUndefined();
   });

   it("stores the names and types of columns, and no path", async () => {
      await record(1, {
         columns: [{ ...ID[0], comment: "SEAL" } as (typeof ID)[number]],
      });
      const [row] = (await rows()) as Record<string, unknown>[];
      expect(row.observed_schema).toBe(JSON.stringify(ID));
      expect(JSON.stringify(row)).not.toContain("orders");
   });
});
