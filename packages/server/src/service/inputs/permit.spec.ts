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

   it("refuses a relation the contract does not hold, and starts no check", async () => {
      const outside = [{ connectionName: "wh", handle: "late" }];
      expect(await ask([], { reads: { inputs: [], outside } })).toEqual({
         refused: { kind: "outside", connectionName: "wh", handle: "late" },
      });
      expect(asked).toEqual([]);
   });
});
