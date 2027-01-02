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
import * as inputKeys from "../address/input_key";
import type { InputContract } from "./contract";
import { duckdbFields } from "./duckdb_contract_types";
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
         [GONE, { malloy: null }],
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

   it("hashes a text once for the object it is of, and again when the text is another", async () => {
      const text = { kind: "sql" as const, asked: "SELECT 1" };
      await record(1, { columns: ID }, { input: text });
      await record(1, GONE);
      const of = {};
      const hash = spyOn(inputKeys, "inputKey");
      try {
         const seenOf = (input: NonNullable<Parameters<typeof seen>[0]>) =>
            observations.seen("e", "db", input, of)?.malloy;
         for (const _ of [1, 2, 3]) expect(seenOf(text)).toBeUndefined();
         expect(hash).toHaveBeenCalledTimes(1);
         // The object was changed in place, or a virtual() handle is another table.
         expect(seenOf(ORDERS)).toBeNull();
         expect(observations.seen("e", "db", { ...text }, of)?.catalog).toEqual(
            ID,
         );
         expect(observations.seen("e", "other", text, of)).toBeUndefined();
         expect(hash).toHaveBeenCalledTimes(3);
         // Another text of the same kind.
         const other = { ...text, asked: "SELECT 2" };
         expect(observations.seen("e", "db", other, of)).toBeUndefined();
         expect(hash).toHaveBeenCalledTimes(4);
         // A check found something else since.
         await record(2, GONE, { input: text });
         expect(seenOf(text)).toBeNull();
      } finally {
         hash.mockRestore();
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
         expect(seen()).toEqual({
            ...before!,
            lastAttempt,
            unfinished,
            answeredAt: at(1),
         });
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

   it("keeps what was found before while the login may not read the catalog", async () => {
      const malloy = [{ name: "id", type: "number" }];
      const refused = { columns: malloy, refused: "permission denied" };
      await record(1, refused);
      expect(seen()).toMatchObject({ checkedAt: at(1), malloy, before: {} });
      await record(2, { columns: ID });
      expect(seen()).toMatchObject({ checkedAt: at(2), catalog: ID });
      expect(seen()).not.toHaveProperty("malloy");
      expect(seen()).not.toHaveProperty("before");
      for (const minute of [3, 4]) {
         await record(minute, refused);
         await restart();
         expect(seen()).toMatchObject({
            checkedAt: at(minute),
            malloy,
            before: { catalog: ID },
         });
      }
      expect(seen()?.changedAt).toBeUndefined();
   });

   it("counts what the catalog lists again, where the rest was not read", async () => {
      const table = inputOf([
         { ...ID[0], type: "number", numberKind: "integer" },
      ]);
      const state = () => judge(table, seen(), NOW).state;
      const malloy = [{ name: "id", type: "number", numberKind: "integer" }];
      await record(1, { columns: ID });
      await record(2, {
         columns: malloy,
         refused: "permission denied",
      } as Reading);
      expect(state()).toBe("bound");
      const listed = [{ name: "id", nativeType: "DATE" }];
      await record(3, { notFinished: "late", listed });
      expect(state()).toBe("broken");
   });

   it("keeps a table's verdict while the login may not read the catalog", async () => {
      const table = inputOf([
         { ...ID[0], type: "number", numberKind: "integer" },
      ]);
      const declared: InputContract = {
         ...table,
         origin: "declared",
         columns: [{ name: "id", type: "number" }],
      };
      const states = () =>
         [table, declared].map((input) => judge(input, seen(), NOW).state);
      const id = { name: "id", type: "number", numberKind: "integer" } as const;
      const text = { name: "id", type: "string" };
      const refused = "permission denied";
      // The first check of all refuses nothing.
      await record(1, { columns: [text], refused });
      expect(states()).toEqual(["bound", "broken"]);
      await record(2, { columns: ID });
      await record(3, { columns: [text], refused });
      expect(states()).toEqual(["bound", "broken"]);
      await record(4, { columns: [{ name: "id", nativeType: "VARCHAR" }] });
      expect(states()).toEqual(["broken", "broken"]);
      await record(5, { columns: [id], refused });
      expect(states()).toEqual(["broken", "bound"]);
      // One captured meanwhile has no type of the database's to be held to.
      const since = inputOf([id]);
      expect(judge(since, seen(), NOW).state).toBe("bound");
      await record(6, GONE);
      expect(states()).toEqual(["broken", "broken"]);
      await record(7, { columns: ID });
      expect(states()).toEqual(["bound", "bound"]);
   });

   for (const [dialect, was, is] of [
      ["postgres", "integer[]", "text[]"],
      ["duckdb", "INTEGER[]", "VARCHAR[]"],
   ]) {
      const whole = {
         name: "id",
         type: "number",
         numberKind: "integer",
      } as const;
      const id = { ...ID[0], ...whole };
      const tags = { name: "tags", type: "array" };
      const read = { ...tags, elementTypeDef: { type: "string" } };
      // As Malloy reads a list of whole numbers on either.
      const [captured] = duckdbFields([
         { name: "tags", nativeType: "INTEGER[]" },
      ]);
      const old = {
         ...inputOf([id, { ...tags, nativeType: was }], dialect),
         schema: { dialect, fields: [captured] },
      };
      const state = (input: InputContract) =>
         judge(input, seen(), { ...NOW, dialect }).state;
      const all = [whole, read];
      const hides: Record<string, Reading> = {
         column: { columns: [id, read] },
         table: { columns: all, notInCatalog: true },
      };
      const failed: Record<string, Reading> = {
         column: { notFinished: "late", listed: ID },
         table: { notFinished: "late", listed: null },
      };
      const refused = { columns: all, refused: "permission denied" };

      for (const what of ["column", "table"]) {
         it(`keeps a changed list on ${dialect} refused once the catalog hides the ${what}`, async () => {
            await record(1, {
               columns: [...ID, { name: "tags", nativeType: is }],
            });
            expect(state(old)).toBe("broken");
            const readings = [
               hides[what],
               hides[what],
               failed[what],
               hides[what],
               refused,
               UNFINISHED,
               refused,
               failed[what],
            ];
            for (const [i, reading] of readings.entries()) {
               await record(2 + i, reading);
               if (i % 2) await restart();
               expect(state(old)).toBe("broken");
            }
            // One captured meanwhile has no type of the database's.
            await record(19, hides[what]);
            const since = {
               ...inputOf([what === "table" ? whole : id, tags], dialect),
               schema: { dialect, fields: [read] },
            };
            expect(state(since)).toBe("bound");
            await record(20, {
               columns: [id, { ...captured, ...tags, nativeType: was }],
            });
            expect(state(old)).toBe("bound");
            expect(seen()?.unfinished).toBeUndefined();
         });
      }
   }

   it("believes a catalog that answers, though Malloy's read was not made", async () => {
      const id = { name: "id", type: "number", numberKind: "integer" } as const;
      const native = inputOf([{ ...ID[0], ...id }]);
      // Its capture never saw the catalog list it.
      const hidden = inputOf([id]);
      const verdicts = () =>
         [native, hidden].map((input) => judge(input, seen(), NOW));
      const unlisted = {
         state: "broken",
         finding: { columns: [{ expected: "INTEGER", unlisted: true }] },
      };
      const missing: Reading = { notFinished: "late", listed: null };
      // Also at the first check of all.
      await record(1, missing);
      await restart();
      expect(verdicts()).toMatchObject([unlisted, { state: "waiting" }]);
      await record(2, { columns: [{ ...ID[0], ...id }] });
      expect(seen()).not.toHaveProperty("later");
      expect(verdicts()).toMatchObject([
         { state: "bound" },
         { state: "bound" },
      ]);
      await record(3, missing);
      expect(seen()).toMatchObject({ checkedAt: at(2), changedAt: at(3) });
      expect(verdicts()).toMatchObject([unlisted, { state: "bound" }]);
      // It lifts no refusal by itself.
      await record(4, { columns: [{ name: "id", nativeType: "DATE" }] });
      await record(5, { notFinished: "late", listed: ID });
      expect(verdicts()[0].state).toBe("broken");
      // A login that may not read it is another matter: nothing changes.
      await record(6, { columns: ID });
      await record(7, { columns: [id], refused: "permission denied" });
      expect(verdicts()[0].state).toBe("bound");
   });

   it("keeps an input refused over an edit of its connection until a check has read it", async () => {
      const id = { name: "id", type: "number" };
      const input = inputOf([{ ...ID[0], type: "number" }]);
      const state = (identity: string, readerVersion = 1) =>
         judge(input, seen(), { ...NOW, identity, readerVersion }).state;
      const denied = { columns: [id], refused: "permission denied" };
      for (const refusal of [
         { columns: [{ name: "id", nativeType: "DATE" }] },
         { columns: [id], notInCatalog: true },
         GONE,
      ] as Reading[]) {
         for (const over of [{ value: "b" }, { readerVersion: 2 }]) {
            const now = () => state(over.value ?? "a", over.readerVersion);
            await record(1, refusal);
            expect(now()).toBe("broken");
            await record(2, UNFINISHED, over);
            await restart();
            expect(now()).toBe("broken");
            await record(3, UNFINISHED, over);
            expect(now()).toBe("broken");
            // Malloy did read one that was gone, with the login's own rights.
            await record(4, denied, over);
            await restart();
            expect(now()).toBe(refusal === GONE ? "bound" : "broken");
            await record(5, { columns: ID }, over);
            expect(now()).toBe("bound");
            await storage.db.run("DELETE FROM input_observations");
            await restart();
         }
      }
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
      // A read that failed changes nothing.
      await record(3, { notFinished: "late" });
      await restart();
      expect(states()).toEqual(["bound", "bound"]);
      await record(4, { columns: [id] });
      expect(seen()).toMatchObject({ checkedAt: at(4), changedAt: at(4) });
      expect(states()).toEqual(["bound", "broken"]);
      // One that no check looks for any more is let go, and is no change.
      await record(5, { columns: [id, hidden] });
      await record(6, { columns: ID });
      expect(seen()).toMatchObject({ checkedAt: at(6), changedAt: at(5) });
      expect(states()).toEqual(["bound", "waiting"]);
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
         const refused = "no right: https://h/f?X-Amz-Signature=SEAL";
         const begins = async (from: number) => {
            await record(from, { columns: ID }, { input });
            expect(warn).not.toHaveBeenCalled();
            await record(from + 1, { columns, refused }, { input });
            await record(from + 2, { columns, refused }, { input });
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
            const [reading] = await readInputs(types, [table]);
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

   it("takes a reading that is older than a check without an answer, and none older than one with", async () => {
      await record(5, UNFINISHED);
      await record(3, { columns: ID });
      expect(seen()).toMatchObject({
         catalog: ID,
         checkedAt: at(3),
         lastAttempt: at(5),
         unfinished: "timed out",
      });
      await record(6, UNFINISHED);
      await record(4, { columns: TWO });
      expect(seen()).toMatchObject({ catalog: TWO, lastAttempt: at(6) });
      await record(7, UNFINISHED);
      await record(3, { columns: ID });
      await record(2, UNFINISHED);
      expect(seen()).toMatchObject({ catalog: TWO, lastAttempt: at(7) });
   });

   it("lets no older reading of another login or reader replace a check without an answer", async () => {
      await record(5, UNFINISHED, { value: "new" });
      const before = seen();
      await record(3, { columns: ID }, { value: "old" });
      await record(3, { columns: ID }, { value: "new", readerVersion: 2 });
      expect(seen()).toEqual(before);
      await record(3, { columns: ID }, { value: "new" });
      expect(seen()?.catalog).toEqual(ID);
   });

   it("writes no row for an environment that is gone", async () => {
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
