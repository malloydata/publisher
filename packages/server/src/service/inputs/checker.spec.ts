// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { type Connection, Malloy } from "@malloydata/malloy";
import { logger } from "../../logger";
import { HeldClock, settled } from "../../test_helpers/check_clock";
import { InputChecker } from "./checker";
import { duckdbFields } from "./duckdb_contract_types";
import * as judging from "./judge";
import { InputObservations } from "./observations";
import type { InputName, Reading } from "./read_inputs";

type Parts = ConstructorParameters<typeof InputChecker>[0];
type Facts = NonNullable<ReturnType<Parts["facts"]>>;
type Input = Parameters<InputChecker["check"]>[1][number];
type Described = Awaited<ReturnType<Parts["describe"]>>;

interface Field {
   name: string;
   type: string;
   numberType?: string;
}

const MINUTE = 60_000;
const ID = [{ name: "id", nativeType: "INTEGER" }];
const input = (
   asked: string,
   kind: InputName["kind"] = "table",
   connectionName = "wh",
): Input => ({
   name: { connectionName, kind, asked },
   contract: {
      connectionName,
      handle: asked,
      kind,
      origin: "inferred",
      columns: [
         {
            name: "id",
            type: "number",
            numberKind: "integer",
            nativeType: "INTEGER",
         },
      ],
      schema: { dialect: "duckdb" },
   },
   capturedBy: { publisher: "0.31.0" } as Input["capturedBy"],
});
const [A, B] = ["a", "b"].map((asked) => input(asked));

let clock: HeldClock;
let intervalMs: number;
let facts: Facts | undefined;
let broken: InputName[];
/** What each table holds, by the text that describes it. */
let holds: Record<string, { name: string; nativeType: string }[]>;
/** What Malloy reads of each table, past the catalog; else it reads none. */
let malloyReads: Record<string, Field[]>;
/** The columns that the loaded versions read of each table. */
let columns: Record<string, string[]>;
/** When set, each describe waits for it. */
let held: PromiseWithResolvers<void> | undefined;
let unreachable: boolean;
let undescribed: boolean;
/** Whether the login may not read the catalog of a database other than DuckDB. */
let catalogDenied: boolean;
/** Why Malloy reads no schema of a table that {@link malloyReads} lacks. */
let schemaError: string;
/** Tables that do not exist. */
let gone: string[];
let sent: string[];
let dialect: string;
/** What a catalog other than DuckDB's lists. */
let catalog: object[];
let onSchemaRead: () => void;
let checker: InputChecker;

beforeEach(async () => {
   clock = new HeldClock(1_000 * MINUTE);
   intervalMs = 15 * MINUTE;
   facts = {
      identity: { value: "one", lasting: true },
      dialect: "duckdb",
      editedAt: clock.now(),
      measured: true,
      needsCompute: false,
   };
   broken = [];
   runsSqlOn = new Set(["wh"]);
   holds = {};
   malloyReads = {};
   dialect = "duckdb";
   catalog = [];
   onSchemaRead = () => {};
   columns = {};
   held = undefined;
   unreachable = false;
   gone = [];
   undescribed = false;
   catalogDenied = false;
   schemaError = "permission denied";
   sent = [];
   checker = new InputChecker({
      observations: await InputObservations.open({
         listInputObservations: async () => [],
         putInputObservations: async () => {},
      }),
      facts: () => facts,
      open: async (_, name) =>
         ({
            name,
            dialectName: dialect,
            runSQL: async () => {
               if (catalogDenied) throw new Error("permission denied");
               return { rows: catalog, totalRows: catalog.length };
            },
            uncachedSchemaRead: async ({ table }: { table: string }) => {
               onSchemaRead();
               const fields =
                  malloyReads[table] ??
                  (holds[table] && duckdbFields(holds[table]));
               return fields
                  ? {
                       schemas: { table: { type: "table", fields } },
                       errors: {},
                    }
                  : { schemas: {}, errors: { table: schemaError } };
            },
            uncachedSqlRead: async ({ selectStr }: { selectStr: string }) => {
               const fields = malloyReads[selectStr];
               return fields
                  ? { structDef: { type: "sql_select", fields } }
                  : { error: "permission denied" };
            },
         }) as unknown as Connection,
      describe: async (_, sql): Promise<Described> => {
         sent.push(sql.replace("SELECT * FROM ", ""));
         await held?.promise;
         const table = sql.replace("SELECT * FROM ", "");
         if (undescribed) return { unsupported: true };
         if (gone.includes(table)) {
            return {
               failed: `Catalog Error: Table with name ${table} does not exist!`,
            };
         }
         return unreachable
            ? { failed: "connect ETIMEDOUT" }
            : { columns: holds[sql.replace("SELECT * FROM ", "")] ?? ID };
      },
      broken: () => broken,
      columns: (_, { asked }) =>
         (columns[asked] ?? []).map((name) => ({ name })),
      intervalMs: () => intervalMs,
      clock,
   });
});

const loaded = new Date(1_000 * MINUTE);
/** The connections that a query runs SQL on; empty, an extract answers it. */
let runsSqlOn: ReadonlySet<string>;
const query = (...inputs: Input[]) =>
   checker.beforeQuery("e", inputs, loaded, runsSqlOn);
const states = async (...inputs: Input[]) =>
   (await query(...inputs)).map((state) => state.verdict.state);
/** {@link states} of a query whose check misses something for the first time, so reads it again. */
async function statesReadAgain(...inputs: Input[]) {
   const answer = states(...inputs);
   await settled();
   await clock.pass(3_000);
   return answer;
}
/** Moves the time on, queries, and says how many statements that sent. */
async function after(minutes: number, ...inputs: Input[]) {
   clock.ms += minutes * MINUTE;
   sent = [];
   await query(...inputs);
   await settled();
   return sent.length;
}

describe("a query", () => {
   it("waits for the first check of an input, then answers by it", async () => {
      expect(await query(A)).toEqual([
         {
            verdict: { state: "bound", widened: [] },
            checkedAt: clock.now(),
            lastAttempt: clock.now(),
         } as never,
      ]);
      holds.b = [{ name: "id", nativeType: "VARCHAR" }];
      expect(await states(B)).toEqual(["broken"]);
   });

   it("is not held back by a check just started for another table", async () => {
      // Two tiles of a dashboard, right after a start without observations.
      held = Promise.withResolvers();
      const first = states(A);
      clock.ms += 10;
      const second = states(B);
      await settled();
      expect(sent).toEqual(["a"]);
      held.resolve();
      expect(await first).toEqual(["bound"]);
      expect(await second).toEqual(["bound"]);
      // No time had to pass, nor for a third once both have ended.
      expect(await states(input("c"))).toEqual(["bound"]);
      expect(clock.timers).toEqual([]);
   });

   it("puts many inputs first read during a check into one that follows, never two at once", async () => {
      held = Promise.withResolvers();
      const first = states(A);
      await settled();
      const many = Array.from({ length: 30 }, (_, i) => input(`t${i}`));
      const answers = many.map((one) => states(one));
      await settled();
      // Nothing beside the running one.
      expect(sent).toEqual(["a"]);
      const running = held;
      held = Promise.withResolvers();
      running.resolve();
      await first;
      await settled();
      // One check has sent for all of them, and has not ended.
      expect(sent.slice(1).sort()).toEqual(
         many.map((one) => one.name.asked).sort(),
      );
      const starts = new Set<number>();
      clock.ms += 1;
      held.resolve();
      await Promise.all(answers);
      for (const state of await query(...many)) {
         starts.add(state.checkedAt!.getTime());
      }
      expect(starts.size).toBe(1);
      expect(sent).toHaveLength(31);
   });

   it("shares one check with twenty others, and waits 5 seconds for one that hangs", async () => {
      held = Promise.withResolvers();
      const answers = Array.from({ length: 20 }, () => states(A));
      await settled();
      expect(sent).toEqual(["a"]);
      await clock.pass(5_000);
      expect(await Promise.all(answers)).toEqual(
         Array.from({ length: 20 }, () => ["waiting"]),
      );
      // The check goes on, and answers the next.
      held.resolve();
      await settled();
      expect(await states(A)).toEqual(["bound"]);
      expect(sent).toEqual(["a"]);
   });

   it("waits once for inputs of two connections", async () => {
      held = Promise.withResolvers();
      const answer = states(A, input("a", "table", "other"));
      await settled();
      expect(sent).toHaveLength(2);
      expect(
         clock.timers.filter((t) => t.at === clock.ms + 5_000),
      ).toHaveLength(1);
      await clock.pass(5_000);
      expect(await answer).toEqual(["waiting", "waiting"]);
      held.resolve();
   });

   it("starts checks by age: none at 14 minutes, one beside it at 40, one it waits for after 2 hours", async () => {
      await query(A);
      expect(await after(14, A)).toBe(0);
      held = Promise.withResolvers();
      expect(await after(26, A)).toBe(1);
      held.resolve();
      await settled();
      held = Promise.withResolvers();
      clock.ms += 120 * MINUTE;
      const answer = states(A);
      let answered = false;
      void answer.then(() => (answered = true));
      await settled();
      expect(answered).toBe(false);
      held.resolve();
      expect(await answer).toEqual(["bound"]);
   });

   it("answers from the last finished check while the database is away, and tries once an hour", async () => {
      await query(A);
      unreachable = true;
      expect(await after(120, A)).toBe(1);
      expect(await states(A)).toEqual(["bound"]);
      expect(await after(50, A)).toBe(0);
      expect(await after(11, A)).toBe(1);
   });

   it("checks a broken input again a minute later, and answers when it is repaired", async () => {
      holds.a = [{ name: "other", nativeType: "INTEGER" }];
      expect(await statesReadAgain(A)).toEqual(["broken"]);
      holds.a = ID;
      expect(await states(A)).toEqual(["broken"]);
      await clock.pass(MINUTE + 1);
      expect(await states(A)).toEqual(["bound"]);
   });

   it("takes the other inputs in use, and the broken ones, into its check", async () => {
      await query(A, B);
      broken = [input("c").name];
      expect(await after(10, A)).toBe(0);
      sent = [];
      expect(await after(6, B)).toBe(3);
      // First the one the query reads, though it does not wait for it.
      expect(sent).toEqual(["b", "c", "a"]);
   });
});

it("logs why a check could not read, once for all the inputs it hit", async () => {
   unreachable = true;
   const warn = spyOn(logger, "warn").mockImplementation(() => logger);
   try {
      await query(A, B);
      expect(warn.mock.calls as unknown[]).toEqual([
         [
            "A check of inputs did not finish",
            {
               environmentId: "e",
               connectionName: "wh",
               inputCount: 2,
               kind: "table",
               table: "a",
               error: "connect ETIMEDOUT",
            },
         ],
      ]);
   } finally {
      warn.mockRestore();
   }
});

/** `asked` as a version relies on it whose capture got these columns. */
const reading = (asked: string, ...columns: object[]): Input => {
   const { name, contract, capturedBy } = input(asked);
   return {
      name,
      contract: { ...contract, columns } as Input["contract"],
      capturedBy,
   };
};
const INTEGER = { name: "id", type: "number", numberKind: "integer" };
const listed = { ...INTEGER, nativeType: "INTEGER" };

describe("a column that the catalog hides", () => {
   const SECRET = { name: "secret", type: "string" };
   const ONE = reading("a", listed);
   const TWO = reading("a", listed, SECRET);
   const READS: Field[] = [
      { name: "id", type: "number", numberType: "integer" },
      { name: "secret", type: "string" },
   ];

   beforeEach(() => void (malloyReads.a = READS));

   for (const [type, state] of [
      ["string", "bound"],
      ["boolean", "broken"],
   ] as const) {
      const changed = () =>
         (malloyReads.a = [READS[0], { name: "secret", type }]);

      it(`is looked for though the version that reads it did not ask (${state})`, async () => {
         changed();
         columns.a = ["id", "secret"];
         expect(await statesReadAgain(ONE)).toEqual(["bound"]);
         expect(await states(TWO)).toEqual([state]);
         expect(sent).toEqual(["a", "a"]);
      });

      it(`is looked for in one check of both versions (${state})`, async () => {
         changed();
         expect(await statesReadAgain(ONE, TWO)).toEqual(["bound", state]);
         expect(sent).toEqual(["a", "a"]);
      });

      it(`is looked for at once by a check that a version starts which nobody told of (${state})`, async () => {
         changed();
         expect(await states(ONE)).toEqual(["bound"]);
         expect(await states(TWO)).toEqual([state]);
         expect(await states(ONE)).toEqual(["bound"]);
         expect(sent).toEqual(["a", "a"]);
      });
   }

   it("is asked for once a minute where Malloy's read gives nothing", async () => {
      malloyReads = {};
      expect(await statesReadAgain(TWO)).toEqual(["waiting"]);
      expect(await states(TWO)).toEqual(["waiting"]);
      expect(sent).toEqual(["a", "a"]);
      expect(await after(1.1, TWO)).toBe(1);
   });
});

describe("the reading of a capture", () => {
   const record = (read: Reading, startedAt = clock.now(), value = "one") =>
      checker.recordReadings("e", [
         {
            input: A.name,
            reading: read,
            startedAt,
            identity: { value, lasting: true },
         },
      ]);
   /** The column is text now, and the catalog no longer lists it. */
   const CHANGED: Reading = {
      columns: [
         { name: "id", type: "string" },
         { name: "day", nativeType: "DATE", type: "date" },
      ],
   };
   const NEW = reading("a", { name: "id", type: "string" });

   it("counts as a check: a version captured after its column changed and was hidden is bound at once", async () => {
      expect(await states(A)).toEqual(["bound"]);
      clock.ms += 1;
      // By the last check alone, the new version would be refused.
      expect(await states(NEW)).toEqual(["broken"]);
      await record(CHANGED);
      expect(await query(NEW)).toMatchObject([
         { verdict: { state: "bound" }, checkedAt: clock.now() },
      ]);
      expect(await states(A)).toEqual(["broken"]);
      expect(sent).toEqual(["a"]);
   });

   it("is not replaced by an older check that ends after it", async () => {
      held = Promise.withResolvers();
      const answer = states(NEW);
      await settled();
      clock.ms += 1;
      await record(CHANGED);
      held.resolve();
      expect(await answer).toEqual(["bound"]);
      expect(sent).toEqual(["a"]);
   });

   it("replaces no newer check, and none of another place", async () => {
      const before = clock.now();
      clock.ms += 1;
      await query(A);
      await record(CHANGED, before);
      expect(await states(A)).toEqual(["bound"]);
      clock.ms += 1;
      await record(CHANGED, clock.now(), "two");
      expect(await states(A)).toEqual(["bound"]);
   });

   it("holds a contract to the database's type, where Malloy reads that otherwise than it did", async () => {
      const huge = { name: "id", type: "number", nativeType: "HUGEINT" };
      await record({ columns: [{ ...huge, numberKind: "float" }] });
      expect(
         await states(reading("a", { ...huge, numberKind: "bigint" })),
      ).toEqual(["bound"]);
      expect(sent).toEqual([]);
   });

   it("that did not look for a hidden column has the next query look at once", async () => {
      const both = reading("a", listed, { name: "secret", type: "string" });
      malloyReads.a = [
         { name: "id", type: "number", numberType: "integer" },
         { name: "secret", type: "string" },
      ];
      expect(await statesReadAgain(both)).toEqual(["bound"]);
      sent = [];
      clock.ms += 10_000;
      await record({ columns: ID });
      expect(await states(both)).toEqual(["bound"]);
      expect(sent).toEqual(["a"]);
   });

   it("that lacks what a loaded version reads is read again before that one is refused", async () => {
      const both = reading("a", listed, {
         name: "day",
         type: "date",
         nativeType: "DATE",
      });
      const whole = [...ID, { name: "day", nativeType: "DATE" }];
      columns.a = ["id", "day"];
      holds.a = whole;
      expect(await states(both)).toEqual(["bound"]);
      clock.ms += 10_000;
      await record({ columns: ID });
      expect(await states(both)).toEqual(["bound"]);
      await clock.pass(3_000);
      expect(await states(both)).toEqual(["bound"]);
      // The second read says the same as the capture.
      clock.ms += 10_000;
      holds.a = ID as typeof whole;
      await record({ columns: ID });
      await clock.pass(3_000);
      expect(await states(both)).toEqual(["broken"]);
   });

   it("leaves a package's own files alone", async () => {
      await checker.recordReadings("e", [
         {
            input: input("data.csv", "table", "duckdb").name,
            reading: CHANGED,
            startedAt: clock.now(),
            identity: { value: "one", lasting: false },
         },
      ]);
      expect(clock.timers).toEqual([]);
   });
});

describe("where Malloy's read may start a warehouse", () => {
   const COLD = reading("db.s.t", INTEGER);
   COLD.contract.schema = { dialect: "snowflake" };
   let schemaReads: () => number;

   beforeEach(() => {
      facts!.dialect = dialect = "snowflake";
      malloyReads["db.s.t"] = [
         { name: "id", type: "number", numberType: "integer" },
      ];
      const times: number[] = [];
      // A second read, 3 seconds later, belongs to the first.
      schemaReads = () =>
         times.filter((t, i) => i === 0 || t - times[i - 1] > 3_000).length;
      onSchemaRead = () => void times.push(clock.ms);
   });

   it("a query makes it for an input never checked, and a request does", async () => {
      expect(await statesReadAgain(COLD)).toEqual(["bound"]);
      expect(schemaReads()).toBe(1);
      clock.ms += MINUTE;
      await checker.check("e", [COLD], clock.now());
      expect(schemaReads()).toBe(2);
   });

   it("a check beside a query does not, and one that an overdue input's query waits for does", async () => {
      await statesReadAgain(COLD);
      await after(40, COLD);
      expect(schemaReads()).toBe(1);
      await after(300, COLD);
      expect(schemaReads()).toBe(2);
      expect(await query(COLD)).toMatchObject([
         { verdict: { state: "bound" }, checkedAt: clock.now() },
      ]);
   });

   it("a check beside a query needs none where the catalog lists the column", async () => {
      const LISTED = reading("db.s.t", {
         ...INTEGER,
         name: "ID",
         nativeType: "NUMBER",
      });
      LISTED.contract.schema = { dialect: "snowflake" };
      const lists = (data_type: string) =>
         (catalog = [
            {
               table_schema: "S",
               table_name: "T",
               column_name: "ID",
               data_type,
            },
         ]);
      lists("NUMBER");
      expect(await states(LISTED)).toEqual(["bound"]);
      lists("TEXT");
      await after(40, LISTED);
      expect(await states(LISTED)).toEqual(["broken"]);
      expect(schemaReads()).toBe(0);
   });

   describe("for a column that the catalog hides beside one that it lists", () => {
      const HALF = reading(
         "db.s.t",
         { ...INTEGER, name: "ID", nativeType: "NUMBER" },
         { name: "HID", type: "string" },
      );
      HALF.contract.schema = { dialect: "snowflake" };
      const reads = (type: string) =>
         (malloyReads["db.s.t"] = [
            { name: "ID", type: "number", numberType: "integer" },
            { name: "HID", type },
         ]);
      const lists = (data_type: string) =>
         (catalog = [
            {
               table_schema: "S",
               table_name: "T",
               column_name: "ID",
               data_type,
            },
         ]);

      beforeEach(async () => {
         facts!.needsCompute = true;
         lists("NUMBER");
         reads("string");
         expect(await statesReadAgain(HALF)).toEqual(["bound"]);
      });

      it("a check that may not read the hidden one finds a change of the listed one", async () => {
         lists("TEXT");
         for (let i = 0; i < 2; i++) await after(10, HALF);
         expect(schemaReads()).toBe(1);
         expect(await query(HALF)).toMatchObject([
            {
               verdict: {
                  finding: {
                     columns: [
                        { name: "ID", expected: "NUMBER", found: "TEXT" },
                     ],
                  },
               },
               unfinished: expect.stringContaining("can start a warehouse"),
            },
         ]);
      });

      it("a check that may not read the hidden one keeps the refusal that was there", async () => {
         reads("boolean");
         await checker.check("e", [HALF], clock.now());
         expect(await states(HALF)).toEqual(["broken"]);
         reads("string");
         runsSqlOn = new Set(["other"]);
         for (let i = 0; i < 10; i++) await after(10, HALF);
         expect(await states(HALF)).toEqual(["broken"]);
         runsSqlOn = new Set(["wh"]);
         await after(2, HALF);
         expect(await states(HALF)).toEqual(["bound"]);
      });

      it("queries answered elsewhere start none, and the next one that runs there finds it", async () => {
         reads("boolean");
         for (const elsewhere of [new Set<string>(), new Set(["other"])]) {
            runsSqlOn = elsewhere;
            for (let i = 0; i < 40; i++) await after(5, HALF);
            expect(schemaReads()).toBe(1);
            expect(await states(HALF)).toEqual(["bound"]);
         }
         // Whenever it comes: the checks for the others do not count for it.
         runsSqlOn = new Set(["wh"]);
         expect(await states(HALF)).toEqual(["broken"]);
         expect(schemaReads()).toBe(2);
      });

      it("steady queries find a change of the hidden one within two hours", async () => {
         reads("boolean");
         let minutes = 0;
         while ((await states(HALF))[0] === "bound" && minutes < 300) {
            await after(5, HALF);
            minutes += 5;
         }
         expect(minutes).toBeLessThanOrEqual(125);
         expect(schemaReads()).toBe(2);
      });
   });

   it("the queries on a broken input do once an hour", async () => {
      malloyReads["db.s.t"] = [{ name: "id", type: "string" }];
      expect(await statesReadAgain(COLD)).toEqual(["broken"]);
      for (let i = 0; i < 5; i++) await after(11, COLD);
      expect(schemaReads()).toBe(1);
      malloyReads["db.s.t"] = [
         { name: "id", type: "number", numberType: "integer" },
      ];
      await after(6, COLD);
      expect(schemaReads()).toBe(2);
      expect(await states(COLD)).toEqual(["bound"]);
   });
});

describe("a table in the middle of a swap, which its catalog misses and Malloy reads", () => {
   const BOTH = reading(
      "db.s.t",
      { ...INTEGER, name: "ID", nativeType: "NUMBER" },
      { name: "DAY", type: "date", nativeType: "DATE" },
   );
   BOTH.contract.schema = { dialect: "snowflake" };
   const row = (column_name: string, data_type: string) => ({
      table_schema: "S",
      table_name: "T",
      column_name,
      data_type,
   });
   const WHOLE = [row("ID", "NUMBER"), row("DAY", "DATE")];

   beforeEach(() => {
      facts!.dialect = dialect = "snowflake";
      catalog = WHOLE;
      malloyReads["db.s.t"] = [
         { name: "ID", type: "number", numberType: "integer" },
         { name: "DAY", type: "date" },
      ];
   });

   for (const [what, during] of [
      ["the table", []],
      ["a column", WHOLE.slice(0, 1)],
   ] as const) {
      it(`is not refused for one read that misses ${what}, checked before or not`, async () => {
         for (const minutes of [0, 40]) {
            clock.ms += minutes * MINUTE;
            catalog = [...during];
            const answer = states(BOTH);
            await settled();
            catalog = WHOLE;
            await clock.pass(3_000);
            expect(await answer).toEqual(["bound"]);
            expect(await states(BOTH)).toEqual(["bound"]);
         }
      });

      it(`is refused once a second read misses ${what} too, and then by one read`, async () => {
         expect(await states(BOTH)).toEqual(["bound"]);
         catalog = [...during];
         clock.ms += 40 * MINUTE;
         malloyReads["db.s.t"] =
            during.length > 0 ? malloyReads["db.s.t"].slice(0, 1) : undefined!;
         schemaError = "Table 'DB.S.T' does not exist or not authorized.";
         const checked = checker.check("e", [BOTH], clock.now());
         await settled();
         expect(await states(BOTH)).toEqual(["bound"]);
         await clock.pass(3_000);
         await checked;
         expect(await query(BOTH)).toMatchObject([
            {
               verdict: {
                  state: "broken",
                  finding: { kind: during.length > 0 ? "columns" : "gone" },
               },
            },
         ]);
         clock.ms += 2 * MINUTE;
         expect(await states(BOTH)).toEqual(["broken"]);
         expect(clock.timers).toEqual([]);
      });
   }
});

describe("an edit of the connection of an input that was refused", () => {
   const edit = (value: string) => {
      clock.ms += MINUTE;
      facts!.identity = { value, lasting: true };
      facts!.editedAt = clock.now();
   };
   beforeEach(async () => {
      holds.a = [{ name: "id", nativeType: "VARCHAR" }];
      expect(await states(A)).toEqual(["broken"]);
   });

   it("lifts nothing where age starts no check, until one has read it", async () => {
      facts!.measured = false;
      edit("two");
      unreachable = true;
      // The first query is not answered either.
      for (let i = 0; i < 3; i++) {
         expect(await query(A)).toMatchObject([
            { verdict: { state: "broken", unread: true } },
         ]);
         await settled();
         clock.ms += 61 * MINUTE;
      }
      unreachable = false;
      holds.a = ID;
      await query(A);
      await settled();
      expect(await states(A)).toEqual(["bound"]);
   });

   it("lifts nothing by a check that got no answer, over a second edit too", async () => {
      unreachable = true;
      for (const value of ["two", "three"]) {
         edit(value);
         expect(await states(A)).toEqual(["broken"]);
      }
      unreachable = false;
      holds.a = ID;
      expect(await after(2, A)).toBe(1);
      expect(await states(A)).toEqual(["bound"]);
   });

   it("lets an input wait that was not refused", async () => {
      expect(await states(B)).toEqual(["bound"]);
      unreachable = true;
      edit("two");
      expect(await states(B)).toEqual(["waiting"]);
   });
});

describe("an input that an earlier release refused", () => {
   const why = {
      code: "load-type-field-mismatch",
      cause: "origin",
   } as const;
   const REFUSED: Input = { ...A, refusedBefore: why };
   const UNREAD: Input = { ...A, refusedBefore: "unread" };
   const refusal = [
      {
         verdict: {
            state: "broken",
            finding: { kind: "refused_before", ...why },
         },
      },
   ];
   const edit = (value: string) => {
      clock.ms += MINUTE;
      facts!.identity = { value, lasting: true };
      facts!.editedAt = clock.now();
   };

   it("answers the query that waited for a check which found it whole", async () => {
      expect(await states(REFUSED)).toEqual(["bound"]);
      // That answer decides alone from then on.
      unreachable = true;
      edit("two");
      expect(await states(REFUSED)).toEqual(["waiting"]);
   });

   it("is refused by what the first check found, once one has read it", async () => {
      holds.a = [{ name: "id", nativeType: "VARCHAR" }];
      expect(await query(REFUSED)).toMatchObject([
         { verdict: { state: "broken", finding: { kind: "columns" } } },
      ]);
   });

   it("stays refused while no check gets an answer", async () => {
      unreachable = true;
      for (let i = 0; i < 2; i++) {
         expect(await query(REFUSED)).toMatchObject(refusal);
         expect(await states(A)).toEqual(["waiting"]);
         clock.ms += 2 * MINUTE;
      }
      unreachable = false;
      expect(await states(REFUSED)).toEqual(["bound"]);
   });

   it("is not answered before a check either where age starts none", async () => {
      facts!.measured = false;
      expect(await states(A)).toEqual(["bound"]);
      const other = { ...B, refusedBefore: why };
      expect(await query(other)).toMatchObject(refusal);
      await settled();
      expect(await states(other)).toEqual(["bound"]);
   });

   it("stays refused while the login may not read the catalog, though Malloy reads the table", async () => {
      facts!.dialect = "postgres";
      dialect = "postgres";
      catalogDenied = true;
      malloyReads.a = [{ name: "id", type: "number", numberType: "integer" }];
      const onPostgres = (refusedBefore?: Input["refusedBefore"]): Input => ({
         ...A,
         contract: { ...A.contract, schema: { dialect: "postgres" } },
         ...(refusedBefore ? { refusedBefore } : {}),
      });
      expect(await states(onPostgres())).toEqual(["bound"]);
      expect(await query(onPostgres(why))).toMatchObject(refusal);
      expect(await states(onPostgres("unread"))).toEqual(["waiting"]);
   });

   it("waits for a check, also where age starts none, when it was refused only until one", async () => {
      facts!.measured = false;
      unreachable = true;
      expect(await states(UNREAD)).toEqual(["waiting"]);
      unreachable = false;
      clock.ms += 2 * MINUTE;
      expect(await states(UNREAD)).toEqual(["bound"]);
      // As any other input from then on.
      unreachable = true;
      edit("two");
      expect(await states(UNREAD)).toEqual(["bound"]);
   });
});

describe("beside a missing table", () => {
   const LOST = input("lost");

   it("answers two tiles on two other tables at once, whether it is known to be gone or not", async () => {
      gone = ["lost"];
      broken = [LOST.name];
      for (const [a, b] of [
         [A, B],
         [input("c"), input("d")],
      ]) {
         held = Promise.withResolvers();
         const tiles = [states(a), states(b)];
         await settled();
         held.resolve();
         // No time passes but what the test lets pass: none.
         expect(await Promise.all(tiles)).toEqual([["bound"], ["bound"]]);
         held = undefined;
         // Now it is known to be gone.
         await clock.pass(3_000);
         expect(await states(LOST)).toEqual(["broken"]);
      }
   });

   it("says that it is broken within the one wait", async () => {
      gone = ["lost"];
      const answer = states(LOST);
      await settled();
      await clock.pass(3_000);
      expect(await answer).toEqual(["broken"]);
   });
});

describe("with checks by age off", () => {
   for (const [why, off] of [
      ["interval 0", () => (intervalMs = 0)],
      ["a database not measured", () => (facts!.measured = false)],
   ] as const) {
      it(`checks once beside the first query after a load and after an edit, and never waits (${why})`, async () => {
         off();
         held = Promise.withResolvers();
         expect(await states(A)).toEqual(["bound"]);
         expect(await states(A)).toEqual(["bound"]);
         await settled();
         expect(sent).toHaveLength(1);
         held.resolve();
         await settled();
         expect(await after(600, A)).toBe(0);
         facts!.editedAt = clock.now();
         expect(await after(1, A)).toBe(1);
         expect(await after(1, A)).toBe(0);
      });
   }

   it("waits for the first check of what DuckDB 1.x captured, and tries a failed one again after a minute", async () => {
      intervalMs = 0;
      const old = {
         ...A,
         capturedBy: { publisher: "0.29.0" } as Input["capturedBy"],
      };
      unreachable = true;
      expect(await states(old)).toEqual(["waiting"]);
      unreachable = false;
      expect(await states(old)).toEqual(["waiting"]);
      await clock.pass(MINUTE + 1);
      expect(await states(old)).toEqual(["bound"]);
      expect(await after(600, old)).toBe(0);
   });

   it("serves a repaired table again within the hour, and asks again after a failed check", async () => {
      intervalMs = 0;
      const table = holds.a;
      holds.a = [{ name: "other", nativeType: "INTEGER" }];
      await query(A);
      await settled();
      await clock.pass(3_000);
      expect(await states(A)).toEqual(["broken"]);
      holds.a = table;
      expect(await after(50, A)).toBe(0);
      expect(await after(11, A)).toBe(1);
      expect(await states(A)).toEqual(["bound"]);
      unreachable = true;
      expect(await query(B)).toMatchObject([{ verdict: { state: "bound" } }]);
      await settled();
      unreachable = false;
      expect(await after(50, B)).toBe(0);
      expect(await after(11, B)).toBe(1);
      expect(await after(600, B)).toBe(0);
   });

   it("checks beside a query that the database rejected, once an hour", async () => {
      intervalMs = 0;
      await query(A);
      await settled();
      sent = [];
      checker.noteRejected("e", [A]);
      await settled();
      expect(sent).toEqual([]);
      const table = holds.a;
      holds.a = [{ name: "other", nativeType: "INTEGER" }];
      clock.ms += 2 * MINUTE;
      checker.noteRejected("e", [A]);
      await settled();
      await clock.pass(3_000);
      expect(await states(A)).toEqual(["broken"]);
      holds.a = table;
      sent = [];
      clock.ms += 2 * MINUTE;
      checker.noteRejected("e", [A]);
      await settled();
      expect(sent).toEqual([]);
   });

   it("refuses by a break that such a check found", async () => {
      intervalMs = 0;
      holds.a = [{ name: "other", nativeType: "INTEGER" }];
      await query(A);
      await settled();
      expect(await states(A)).toEqual(["bound"]);
      await clock.pass(3_000);
      expect(await states(A)).toEqual(["broken"]);
   });
});

describe("a database whose checks stopped getting an answer", () => {
   it("holds up one query, and no later one, until a check succeeds", async () => {
      await query(A);
      unreachable = true;
      clock.ms += 90 * MINUTE;
      held = Promise.withResolvers();
      const first = query(A);
      await settled();
      held.resolve();
      expect(await first).toMatchObject([{ verdict: { state: "bound" } }]);
      for (let i = 0; i < 3; i++) {
         clock.ms += 61 * MINUTE;
         held = Promise.withResolvers();
         sent = [];
         // The check has not ended, and the query has its answer.
         expect(await states(A)).toEqual(["bound"]);
         await settled();
         expect(sent).toEqual(["a"]);
         held.resolve();
         await settled();
      }
      unreachable = false;
      clock.ms += 61 * MINUTE;
      await query(A);
      await settled();
      expect(await query(A)).toMatchObject([{ checkedAt: clock.now() }]);
   });
});

describe("where a catalog read needs running compute", () => {
   beforeEach(() => (facts!.needsCompute = true));

   it("checks hourly while queries are rare", async () => {
      await query(A);
      expect(await after(50, A)).toBe(0);
      expect(await after(20, A)).toBe(1);
   });

   it("checks at the normal interval while queries keep it running", async () => {
      await query(A);
      expect(await after(10, A)).toBe(0);
      expect(await after(10, A)).toBe(1);
   });

   it("lets a dashboard's other tiles answer as the first does, beside its check", async () => {
      await query(A);
      clock.ms += 90 * MINUTE;
      held = Promise.withResolvers();
      // Neither waits for the check, which has not ended.
      expect(await states(A)).toEqual(["bound"]);
      expect(await states(A)).toEqual(["bound"]);
      held.resolve();
      await settled();
      expect(sent).toEqual(["a", "a"]);
   });

   it("counts a build as such use", async () => {
      await query(A);
      clock.ms += 20 * MINUTE;
      checker.noteUse("e", "wh");
      expect(await after(0, A)).toBe(1);
   });
});

describe("a build or a request", () => {
   it("checks whatever the age, and says when the check began", async () => {
      await query(A);
      clock.ms += 1;
      const [state] = await checker.check("e", [A], clock.now());
      expect(state.checkedAt).toEqual(clock.now());
      expect(sent).toEqual(["a", "a"]);
   });

   it("waits for a minute at most, then says how the input stood before", async () => {
      await query(A);
      const before = clock.now();
      clock.ms += 1;
      held = Promise.withResolvers();
      const asked = checker.check("e", [A], clock.now());
      await settled();
      await clock.pass(MINUTE);
      const [state] = await asked;
      expect(state.checkedAt).toEqual(before);
      held.resolve();
   });

   it("does not wait for the hour after a check that did not finish, and shows that none did", async () => {
      await query(A);
      const before = clock.now();
      unreachable = true;
      for (let i = 0; i < 2; i++) {
         clock.ms += 1;
         const [state] = await checker.check("e", [A], clock.now());
         expect(state.verdict.state).toBe("bound");
         expect(state.checkedAt).toEqual(before);
      }
      expect(sent).toHaveLength(3);
   });

   it("is told that an input never checked is waiting, also with checks by age off", async () => {
      intervalMs = 0;
      unreachable = true;
      const [state] = await checker.check("e", [A], clock.now());
      expect(state.verdict).toEqual({ state: "waiting" });
   });
});

describe("what no check can tell", () => {
   it("answers for a package's own files: bound, never checked, beside an input that is", async () => {
      const own = input("data/orders.parquet", "table", "duckdb");
      const all = [own, A, input("SELECT 1 AS id", "sql", "duckdb")];
      expect(await states(own)).toEqual(["bound"]);
      expect(await states(...all)).toEqual(["bound", "bound", "bound"]);
      const checked = await checker.check("e", all, clock.now());
      expect(checked.map((state) => state.verdict.state)).toEqual([
         "bound",
         "bound",
         "bound",
      ]);
      // Once for the query and once for the request.
      expect(sent).toEqual(["a", "a"]);
      // Settings name no such connection, which is no break either.
      facts = undefined;
      expect(await states(own)).toEqual(["bound"]);
   });

   it("reads by Malloy a text that nothing describes, and refuses it when that changed", async () => {
      const text = input("SELECT 2 AS id", "sql");
      undescribed = true;
      malloyReads["SELECT 2 AS id"] = [
         { name: "id", type: "number", numberType: "integer" },
      ];
      expect(await states(text)).toEqual(["bound"]);
      malloyReads["SELECT 2 AS id"] = [{ name: "id", type: "string" }];
      await checker.check("e", [text], clock.now());
      expect(await states(text)).toEqual(["broken"]);
   });

   it("asks no database where the settings alone show the break", async () => {
      facts!.dialect = "postgres";
      expect(await states(A)).toEqual(["broken"]);
      facts = undefined;
      expect(await states(A)).toEqual(["broken"]);
      await checker.check("e", [A], clock.now());
      expect(sent).toEqual([]);
   });
});

it("drops a check that an edit of the connection's place overtook, and checks the new place", async () => {
   held = Promise.withResolvers();
   const answer = states(A);
   await settled();
   facts = { ...facts!, identity: { value: "two", lasting: true } };
   held.resolve();
   expect(await answer).toEqual(["waiting"]);
   expect(await states(A)).toEqual(["bound"]);
   expect(sent).toHaveLength(2);
});

describe("compiles nothing", () => {
   const spies = () => [
      spyOn(Malloy, "compile").mockImplementation(refuse),
      spyOn(Malloy, "parse").mockImplementation(refuse),
   ];
   const refuse = (): never => {
      throw new Error("a check compiled");
   };
   let restore: ReturnType<typeof spies>;
   beforeEach(() => void (restore = spies()));
   afterEach(() => restore.forEach((spy) => void spy.mockRestore()));

   it("in a check that a query waits for, one beside it, one asked for, and after each edit", async () => {
      expect(await states(A, input("SELECT 1 AS id", "sql"))).toEqual([
         "bound",
         "bound",
      ]);
      expect(await after(40, A)).toBeGreaterThan(0);
      await checker.check("e", [A], clock.now());
      facts = { ...facts!, identity: { value: "two", lasting: false } };
      await clock.pass(2 * MINUTE);
      expect(await states(A)).toEqual(["bound"]);
      facts.dialect = "postgres";
      expect(await states(A)).toEqual(["broken"]);
      for (const spy of restore) expect(spy).not.toHaveBeenCalled();
   });
});

describe("how inputs stand, asked at every poll", () => {
   const many = Array.from({ length: 20 }, (_, i) => input(`t${i}`));
   const standing = (...inputs: Input[]) =>
      checker.states("e", inputs).map(({ verdict }) => verdict.state);
   let judge: ReturnType<typeof spyOn<typeof judging, "judge">>;
   beforeEach(async () => {
      await query(...many);
      judge = spyOn(judging, "judge");
   });
   afterEach(() => judge.mockRestore());

   it("compares no columns again while nothing changed", () => {
      standing(...many);
      judge.mockClear();
      for (let poll = 0; poll < 3; poll++) {
         expect(standing(...many)).toEqual(many.map(() => "bound"));
      }
      expect(judge).not.toHaveBeenCalled();
   });

   it("tells of a change at once: of a table, a setting, a release or a contract", async () => {
      const [one, other] = many;
      expect(standing(one, other)).toEqual(["bound", "bound"]);
      holds.t0 = [{ name: "id", nativeType: "VARCHAR" }];
      clock.ms += MINUTE;
      await checker.check("e", [one, other], clock.now());
      expect(standing(one, other)).toEqual(["broken", "bound"]);

      facts = { ...facts!, identity: { value: "two", lasting: true } };
      expect(standing(one, other)).toEqual(["broken", "waiting"]);
      facts = { ...facts, dialect: "postgres" };
      expect(checker.states("e", [other])[0].verdict).toMatchObject({
         finding: { kind: "dialect_changed" },
      });
      facts = {
         ...facts,
         identity: { value: "one", lasting: true },
         dialect: "duckdb",
      };
      expect(standing(one, other)).toEqual(["broken", "bound"]);
      facts = undefined;
      expect(standing(other)).toEqual(["broken"]);
   });

   it("judges a contract that two releases captured by each one's rules", () => {
      const [one] = many;
      const older = { ...one, capturedBy: { publisher: "0.25.0" } };
      standing(one, older as Input);
      judge.mockClear();
      standing(one, older as Input, one);
      expect(judge).not.toHaveBeenCalled();
      standing({ ...one, capturedBy: undefined });
      expect(judge).toHaveBeenCalledTimes(1);
   });

   it("keeps two environments apart that share a contract", async () => {
      holds.t0 = [{ name: "id", nativeType: "VARCHAR" }];
      await checker.beforeQuery("other", [many[0]], loaded, runsSqlOn);
      const inOther = () => checker.states("other", [many[0]])[0].verdict.state;
      expect([inOther(), ...standing(many[0])]).toEqual(["broken", "bound"]);
      expect([inOther(), ...standing(many[0])]).toEqual(["broken", "bound"]);
   });
});
