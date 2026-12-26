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
import { judge as judgeBy } from "./judge";
import { InputObservations } from "./observations";
import { nativeTypes, readInputs, type Reading } from "./read_inputs";

/** Over a contract that this release captured. */
const judge = (
   ...args: [
      Parameters<typeof judgeBy>[0],
      Parameters<typeof judgeBy>[1],
      Parameters<typeof judgeBy>[2],
   ]
) => judgeBy(...args, { publisher: "0.31.0" });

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
const NOW = { identity: "a", dialect: "duckdb", readerVersion: 1 };
const inputOf = (
   columns: InputContract["columns"],
   dialect = "duckdb",
): InputContract => ({
   connectionName: "db",
   handle: "orders",
   kind: "table",
   origin: "inferred",
   columns,
   schema: { dialect },
});
const rows = () => storage.db.all("SELECT * FROM input_observations");

describe("InputObservations", () => {
   it("keeps over a restart what each check found", async () => {
      for (const [reading, found] of [
         [{ columns: [...TWO].reverse() }, { catalog: TWO }],
         [GONE, { catalog: null, malloy: null }],
      ] as const) {
         await record(1, reading as Reading);
         const before = seen();
         expect(before).toMatchObject({
            lastAttempt: at(1),
            checkedAt: at(1),
            ...found,
         });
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

   it("keeps the catalog's last word while it gives none", async () => {
      const malloy = [{ name: "id", type: "number" }];
      await record(1, { columns: malloy });
      await restart();
      expect(seen()).toMatchObject({ checkedAt: at(1), malloy });
      expect(seen()).not.toHaveProperty("catalog");
      await record(2, { columns: ID });
      expect(seen()).toMatchObject({ checkedAt: at(2), catalog: ID });
      expect(seen()).not.toHaveProperty("malloy");
      expect(seen()?.changedAt).toBeUndefined();
      await record(3, { columns: malloy });
      expect(seen()).toMatchObject({
         checkedAt: at(2),
         lastAttempt: at(3),
         catalog: ID,
         malloy,
         old: "catalog",
         unfinished: expect.any(String),
      });
      expect(seen()?.changedAt).toBeUndefined();
   });

   it("shows by Malloy's types a change after the login lost the catalog", async () => {
      const input = inputOf([
         { ...ID[0], type: "number", numberKind: "integer" },
         { ...TWO[0], type: "date" },
      ]);
      const id = { name: "id", type: "number", numberKind: "integer" } as const;
      const day = { name: "at", type: "date" };
      await record(1, { columns: TWO });
      await record(2, { columns: [id, day] });
      expect(judge(input, seen(), NOW).state).toBe("bound");
      await record(3, { columns: [{ name: "id", type: "string" }] });
      await restart();
      expect(seen()?.changedAt).toEqual(at(3));
      expect(judge(input, seen(), NOW)).toEqual({
         state: "broken",
         finding: {
            kind: "columns",
            columns: [
               { name: "at", expected: "DATE" },
               { name: "id", expected: "integer", found: "string" },
            ].reverse(),
         },
      });
      // And what the database itself said last still counts.
      await record(4, { columns: [{ name: "id", nativeType: "DATE" }] });
      await record(5, { columns: [id, day] });
      expect(judge(input, seen(), NOW)).toMatchObject({
         finding: {
            columns: [
               { expected: "INTEGER", found: "DATE" },
               { expected: "DATE", unlisted: true },
            ],
         },
      });
   });

   it("lets a version wait for a column that the catalog hides, and no other", async () => {
      const id = { ...ID[0], type: "number" };
      const hidden = { name: "hidden", type: "string" };
      const states = () =>
         [[id], [id, hidden]].map(
            (columns) => judge(inputOf(columns), seen(), NOW).state,
         );
      // The version that does not read it checks first.
      await record(1, { columns: ID });
      expect(states()).toEqual(["bound", "waiting"]);
      await record(2, { columns: [id, hidden] });
      expect(states()).toEqual(["bound", "bound"]);
      expect(seen()?.unfinished).toBeUndefined();
      // Malloy's read failed, so what it read last of the column stays.
      await record(3, { columns: ID, unread: "late" });
      expect(seen()).toMatchObject({
         checkedAt: at(2),
         lastAttempt: at(3),
         catalog: ID,
         malloy: [hidden],
         old: "malloy",
         unfinished: expect.any(String),
      });
      await restart();
      expect(states()).toEqual(["bound", "bound"]);
      const added = { name: "added", type: "string" };
      expect(judge(inputOf([id, added]), seen(), NOW)).toEqual({
         state: "waiting",
         notLookedFor: true,
      });
      await record(4, { columns: [id] });
      expect(seen()).toMatchObject({ checkedAt: at(4), changedAt: at(4) });
      expect(states()).toEqual(["bound", "broken"]);
      // One that no check looks for any more is let go, and is no change.
      await record(5, { columns: [id, hidden] });
      await record(6, { columns: ID });
      expect(seen()).toMatchObject({ checkedAt: at(6), changedAt: at(5) });
      expect(seen()).not.toHaveProperty("malloy");
      expect(seen()?.unfinished).toBeUndefined();
      expect(states()).toEqual(["bound", "waiting"]);
   });

   for (const [dialect, was, is] of [
      ["postgres", "integer[]", "text[]"],
      ["duckdb", "INTEGER[]", "VARCHAR[]"],
   ]) {
      const id = { ...ID[0], type: "number" };
      const tags = { name: "tags", type: "array" };
      const old = inputOf([id, { ...tags, nativeType: was }], dialect);
      const state = (input: InputContract) =>
         judge(input, seen(), { ...NOW, dialect }).state;
      const hides: Record<string, Reading> = {
         column: { columns: [id, tags] },
         table: {
            columns: [{ name: "id", type: "number" }, tags],
            notInCatalog: true,
         },
      };
      const failed: Record<string, Reading> = {
         column: { columns: ID, unread: "late" },
         table: { gone: true, byCatalogOnly: { malloyAnswered: false } },
      };
      const all = { columns: [{ name: "id", type: "number" }, tags] };

      for (const what of ["column", "table"]) {
         it(`keeps a changed list on ${dialect} refused once the catalog hides the ${what}`, async () => {
            await record(1, {
               columns: [...ID, { name: "tags", nativeType: is }],
            });
            expect(state(old)).toBe("broken");
            // Hidden; read by none; and then with no catalog at all.
            const readings = [
               hides[what],
               hides[what],
               failed[what],
               hides[what],
               { ...all, unread: "permission denied" },
               failed[what],
               all,
            ];
            for (const [i, reading] of readings.entries()) {
               await record(2 + i, reading);
               if (i % 2) await restart();
               expect(state(old)).toBe("broken");
            }
            // One captured meanwhile has no type of the database's.
            const since = inputOf(
               [what === "table" ? { name: "id", type: "number" } : id, tags],
               dialect,
            );
            expect(state(since)).toBe("bound");
            await record(20, {
               columns: [...ID, { name: "tags", nativeType: was }],
            });
            expect(state(old)).toBe("bound");
            expect(state(since)).toBe("bound");
            expect(seen()?.unfinished).toBeUndefined();
         });
      }
   }

   it("lifts no refusal by a read that failed", async () => {
      const x = { name: "x", type: "number", numberKind: "integer" } as const;
      const states = () =>
         [inputOf([{ ...x, nativeType: "INTEGER" }]), inputOf([x])].map(
            (input) => judge(input, seen(), NOW).state,
         );
      await record(1, {
         columns: [...ID, { name: "x", nativeType: "INTEGER" }],
      });
      expect(states()).toEqual(["bound", "bound"]);
      const id = { ...ID[0], type: "number" };
      const failed = { columns: ID, unread: "late" };
      for (const [minute, reading] of [
         [2, { columns: [id, { name: "x", type: "string" }] }],
         [3, failed],
         [4, { columns: [id, { name: "x", type: "string" }] }],
      ] as [number, Reading][]) {
         await record(minute, reading);
         expect(states()).toEqual(["broken", "broken"]);
      }
      // Nor does a failed read hide what the catalog says.
      await record(5, {
         columns: [{ name: "id", nativeType: "DATE" }],
         unread: "late",
      });
      expect(judge(inputOf([id]), seen(), NOW).state).toBe("broken");
   });

   it("holds a version published since to no type from before", async () => {
      const x = { name: "x", type: "number", numberKind: "integer" } as const;
      const id = { ...ID[0], type: "number" };
      const before = { columns: [...ID, { name: "x", nativeType: "DATE" }] };
      const since = () => judge(inputOf([x]), seen(), NOW).state;
      await record(1, before);
      expect(since()).toBe("broken");
      // The column hidden, or the whole catalog.
      for (const reading of [
         { columns: [id, x] },
         { columns: [{ name: "id", type: "number" }, x] },
      ] as Reading[]) {
         await record(2, before);
         await record(3, reading);
         expect(since()).toBe("bound");
         await record(4, { columns: ID, unread: "late" });
         expect(since()).toBe("bound");
      }
   });

   it("holds a new contract to the reading of its own capture", async () => {
      const day = { name: "day", type: "date", nativeType: "DATE" };
      await record(1, { columns: ID });
      const added = inputOf([{ ...ID[0], type: "number" }, day]);
      expect(judge(added, seen(), NOW)).toMatchObject({
         finding: { columns: [{ name: "day", unlisted: true }] },
      });
      const warn = spyOn(logger, "warn");
      try {
         await record(2, { columns: [{ ...ID[0], type: "number" }, day] });
         expect(judge(added, seen(), NOW).state).toBe("bound");
         // Malloy's types beside the catalog's are no sign that it failed.
         expect(warn).not.toHaveBeenCalled();
      } finally {
         warn.mockRestore();
      }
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
      const id = { name: "id", type: "number" };
      const states = () =>
         [inputOf([id]), inputOf([{ ...id, ...ID[0] }])].map(
            (input) => judge(input, seen(), NOW).state,
         );
      await record(0, byCatalog);
      expect(seen()).toMatchObject({ unfinished: expect.any(String) });
      expect(states()).toEqual(["waiting", "waiting"]);
      const malloy: Reading = { columns: [id], notInCatalog: true };
      await record(1, malloy);
      expect(states()).toEqual(["bound", "broken"]);
      await record(2, byCatalog);
      expect(seen()).toMatchObject({
         checkedAt: at(1),
         lastAttempt: at(2),
         malloy: [id],
         unfinished: expect.any(String),
      });
      expect(states()).toEqual(["bound", "broken"]);
      await record(3, { columns: ID });
      expect(states()).toEqual(["bound", "bound"]);
      // Its catalog did list it, and no longer does.
      await record(4, malloy);
      expect(seen()).toMatchObject({ checkedAt: at(4), catalog: null });
      expect(states()).toEqual(["bound", "broken"]);
   });

   it("believes the catalog at first when Malloy's read was refused too", async () => {
      await record(1, { gone: true, byCatalogOnly: { malloyAnswered: true } });
      expect(seen()).toMatchObject({ checkedAt: at(1), malloy: null });
      expect(judge(inputOf([]), seen(), NOW)).toEqual({
         state: "broken",
         finding: { kind: "gone" },
      });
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
      expect(seen()?.catalog).toEqual(ID);
   });

   it("writes no row for what is never checked again, nor for an environment that is gone", async () => {
      await record(1, { notRechecked: true });
      expect(seen()).toBeUndefined();
      await record(1, { columns: ID }, { environment: "deleted" });
      expect(await rows()).toEqual([]);
   });

   it("keeps in memory alone what belongs to an identity that does not last", async () => {
      await record(1, { columns: ID }, { lasting: false });
      expect(seen()?.catalog).toEqual(ID);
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
         expect(seen(input)?.catalog).toEqual(ID);
      }
      expect(await rows()).toEqual([]);

      const named = { kind: "sql", asked: "SELECT f()" } as const;
      const columns = [{ name: `read('${signed}')`, nativeType: "VARCHAR" }];
      await record(1, { columns }, { input: named });
      expect(seen(named)?.catalog).toEqual(columns);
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
      expect(row.observed_schema).toBe(JSON.stringify({ catalog: ID }));
      expect(JSON.stringify(row)).not.toContain("orders");
   });
});
