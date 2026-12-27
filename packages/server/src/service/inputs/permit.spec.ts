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
      runs: true,
      ...request,
   });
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

   it("lets a broken input pass where breaks are only reported", async () => {
      const reportsBreaks = true;
      expect(await ask(["broken"], { reportsBreaks })).toHaveProperty("permit");
      expect(await ask(["broken", "waiting"], { reportsBreaks })).toEqual({
         waiting: true,
      });
   });

   it("refuses a relation the contract does not hold, and starts no check", async () => {
      const outside = [{ connectionName: "wh", handle: "late" }];
      expect(await ask([], { reads: { inputs: [], outside } })).toEqual({
         refused: { kind: "outside", connectionName: "wh", handle: "late" },
      });
      expect(asked).toEqual([]);
   });
});
