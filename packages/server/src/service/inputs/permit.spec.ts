// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import type { InputState, VersionInput } from "./checker";
import { askPermit, type PermitRequest } from "./permit";

const input = (asked: string): VersionInput => ({
   name: { connectionName: "wh", kind: "table", asked },
   contract: {
      connectionName: "wh",
      handle: asked,
      kind: "table",
      origin: "inferred",
      columns: [],
   },
   capturedBy: undefined,
});
const STATES: Record<string, InputState> = {
   bound: { verdict: { state: "bound", widened: [] } },
   waiting: { verdict: { state: "waiting" } },
   broken: {
      verdict: { state: "broken", finding: { kind: "gone" } },
   },
   moved: {
      verdict: {
         state: "broken",
         finding: {
            kind: "dialect_changed",
            expected: "duckdb",
            found: "postgres",
         },
      },
   },
};

let asked: string[][];
let runsSqlOn: ReadonlySet<string>;
/** Each input stands as its name says. */
const checker = {
   beforeQuery: async (
      _environment: string,
      inputs: readonly VersionInput[],
      _loadedAt: Date,
      connections: ReadonlySet<string>,
   ) => {
      runsSqlOn = connections;
      asked.push(inputs.map((i) => i.name.asked));
      return inputs.map((i) => STATES[i.name.asked]);
   },
};
const ask = (inputs: string[], request: Partial<PermitRequest> = {}) => {
   asked = [];
   return askPermit(checker, {
      environmentId: "e",
      loadedAt: new Date(0),
      reads: { inputs: inputs.map(input), outside: [] },
      sql: [],
      facts: [],
      scopes: () => new Map(),
      runs: true,
      ...request,
   });
};
const managed = {
   scopes: () =>
      new Map([
         [
            "lake",
            { schemas: new Set(["main"]), publisherSchemas: new Set<string>() },
         ],
      ]),
   sql: [
      {
         connection: "lake",
         what: "A .sql() source",
         sql: "SELECT * FROM hr.t",
      },
   ],
};

describe("askPermit", () => {
   it("judges again by the columns that the query reads, and goes by that", async () => {
      const column = (name: string) => ({ name, type: "number" });
      const whole = input("t");
      whole.contract.columns = [column("k"), column("spare")];
      const changed: InputState = {
         verdict: {
            state: "broken",
            finding: {
               kind: "columns",
               columns: [{ name: "spare", expected: "number" }],
            },
         },
      };
      for (const [then, answer] of [
         ["bound", { permit: {} }],
         ["waiting", { waiting: true }],
         ["broken", { refused: { finding: { kind: "gone" } } }],
      ] as const) {
         for (const wasFound of [true, false]) {
            const judged = (inputs: readonly VersionInput[]) =>
               inputs.map(({ contract }) =>
                  contract.columns.length > 1 ? changed : STATES[then],
               );
            const calls: number[] = [];
            const got = await askPermit(
               {
                  states: (_, inputs) =>
                     wasFound ? judged(inputs) : [STATES.bound],
                  beforeQuery: async (_, inputs) => {
                     calls.push(inputs[0].contract.columns.length);
                     return judged(inputs);
                  },
               },
               {
                  environmentId: "e",
                  loadedAt: new Date(0),
                  reads: { inputs: [whole], outside: [] },
                  sql: [],
                  facts: [],
                  scopes: () => new Map(),
                  runs: true,
                  asRead: async () => (one) => ({
                     ...one,
                     columns: one.columns.slice(0, 1),
                  }),
               },
            );
            expect(got).toMatchObject(answer);
            // What was found before is asked for by those columns at once.
            expect(calls).toEqual(wasFound ? [1] : [2, 1]);
         }
      }
   });

   it("tells the checker which connections the query runs SQL on", async () => {
      const bound = input("bound");
      const elsewhere = {
         ...bound,
         name: { ...bound.name, connectionName: "other" },
      };
      await ask([], { reads: { inputs: [bound, elsewhere], outside: [] } });
      expect([...runsSqlOn].sort()).toEqual(["other", "wh"]);
   });

   it("tells the checker of none for a query that will not run", async () => {
      await ask(["bound"], { runs: false });
      expect([...runsSqlOn]).toEqual([]);
   });

   it("permits a query whose every input is bound, and one that reads none", async () => {
      expect(await ask(["bound", "bound"])).toHaveProperty("permit");
      expect(await ask([])).toHaveProperty("permit");
   });

   it("waits while an input has no check that counts", async () => {
      expect(await ask(["bound", "waiting"])).toEqual({ waiting: true });
   });

   it("refuses for a broken input, whatever another waits for", async () => {
      for (const inputs of [
         ["waiting", "broken"],
         ["broken", "waiting"],
      ]) {
         expect(await ask(inputs)).toEqual({
            refused: {
               kind: "input",
               input: input("broken"),
               finding: { kind: "gone" },
            },
         });
      }
   });

   it("lets a broken input pass where breaks are only reported, and nothing else", async () => {
      const reportsBreaks = true;
      expect(await ask(["broken"], { reportsBreaks })).toHaveProperty("permit");
      expect(await ask(["broken", "waiting"], { reportsBreaks })).toEqual({
         waiting: true,
      });
      expect(
         await ask(["broken"], { reportsBreaks, ...managed }),
      ).toHaveProperty("refused");
   });

   it("refuses for a connection of another kind, also where breaks are only reported", async () => {
      for (const reportsBreaks of [false, true]) {
         for (const inputs of [
            ["moved"],
            ["bound", "moved"],
            ["waiting", "moved"],
            ["moved", "waiting"],
         ]) {
            for (const runs of [true, false]) {
               expect(await ask(inputs, { reportsBreaks, runs })).toMatchObject(
                  {
                     refused: {
                        kind: "input",
                        finding: { kind: "dialect_changed" },
                     },
                  },
               );
            }
         }
      }
      expect(
         await ask(["broken", "moved"], { reportsBreaks: true }),
      ).toMatchObject({ refused: { finding: { kind: "dialect_changed" } } });
   });

   it("asks the settings first: SQL they do not allow starts no check", async () => {
      expect(await ask(["waiting"], managed)).toMatchObject({
         refused: { kind: "sql", detail: expect.stringContaining("'hr.t'") },
      });
      expect(asked).toEqual([]);
   });

   it("waits for a connection that does not open, also where breaks are only reported", async () => {
      const { sql } = managed;
      const scopes = () => new Map([["lake", "away" as const]]);
      for (const reportsBreaks of [false, true]) {
         expect(await ask(["bound"], { sql, scopes, reportsBreaks })).toEqual({
            waiting: true,
            unread: "input",
         });
      }
      expect(asked).toEqual([]);
   });

   it("refuses a relation the contract does not hold, and starts no check", async () => {
      const outside = [{ connectionName: "wh", handle: "late" }];
      expect(await ask([], { reads: { inputs: [], outside } })).toEqual({
         refused: { kind: "outside", connectionName: "wh", handle: "late" },
      });
      expect(asked).toEqual([]);
   });

   it("asks the settings again after the check, for an edit made while it ran", async () => {
      const answer = await ask(["waiting"], {
         ...managed,
         scopes: () =>
            asked.length > 0
               ? managed.scopes()
               : new Map([["lake", "not_held" as const]]),
      });
      expect(answer).toMatchObject({ refused: { kind: "sql" } });
   });
});
