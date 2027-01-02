// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { checksForBuild, readsOfBuild } from "./build_checks";
import type { InputState, VersionInput } from "./checker";
import type { VersionContract } from "./contract";
import { askPermit } from "./permit";

const NOW = new Date(1_000);
const BEFORE = new Date(999);
const bound: InputState = {
   verdict: { state: "bound", widened: [] },
};
const broken: InputState["verdict"] = {
   state: "broken",
   finding: { kind: "gone" },
};

const input = (asked: string, connectionName: string): VersionInput => ({
   name: { connectionName, kind: "table", asked },
   contract: {
      connectionName,
      handle: asked,
      kind: "table",
      origin: "inferred",
      columns: [],
   },
   capturedBy: undefined,
});

/** The answer to a step at NOW whose inputs stand so after its check. */
async function ask(states: InputState[], connectionName = "wh") {
   const used: string[] = [];
   const starts: Date[] = [];
   const answer = await askPermit(
      checksForBuild(
         {
            noteUse: (_, name) => void used.push(name),
            check: async (_, __, notBefore) => {
               starts.push(notBefore);
               return states;
            },
         },
         NOW,
      ),
      {
         environmentId: "e",
         loadedAt: new Date(0),
         reads: {
            inputs: states.map((_, i) => input(`t${i}`, connectionName)),
            outside: [],
         },
         sql: [],
         facts: [],
         scopes: () => new Map(),
         runs: true,
      },
   );
   return { answer, used, starts };
}

describe("a step of a build", () => {
   it("goes on over an input that a check begun at the step found bound", async () => {
      const { answer, used, starts } = await ask([
         { ...bound, checkedAt: NOW },
      ]);
      expect(answer).toHaveProperty("permit");
      expect(starts).toEqual([NOW]);
      expect(used).toEqual(["wh"]);
   });

   it("waits for one that the check did not reach, however it stood before", async () => {
      for (const state of [
         bound,
         { ...bound, checkedAt: BEFORE },
         { ...bound, checkedAt: NOW, verdict: { state: "waiting" as const } },
      ]) {
         const { answer } = await ask([{ ...bound, checkedAt: NOW }, state]);
         expect(answer).toEqual({ waiting: true });
      }
   });

   it("is refused for a broken one, also where the check did not reach it", async () => {
      for (const checkedAt of [NOW, BEFORE]) {
         const { answer } = await ask([
            bound,
            { ...bound, verdict: broken, checkedAt },
         ]);
         expect(answer).toMatchObject({
            refused: { finding: { kind: "gone" } },
         });
      }
   });

   it("is not held up by a file of the package itself", async () => {
      const file = await ask([bound], "duckdb");
      expect(file.answer).toHaveProperty("permit");
   });
});

it("a build's reads are of the form that runs, and its author SQL of the form as written", () => {
   const table = (tablePath: string) => ({
      type: "table",
      name: tablePath,
      tablePath,
      dialect: "duckdb",
      connection: "wh",
      fields: [],
   });
   const query = (tablePath: string) => ({
      query: { type: "query", structRef: table(tablePath), pipeline: [] },
      contents: {},
      givens: undefined,
   });
   const contract = {
      inputs: [input("raw", "wh").contract],
   } as unknown as VersionContract;
   const { reads, sql } = readsOfBuild(
      { built: query("stored"), written: query("raw") },
      contract,
      { tableOf: (_, handle) => handle, isStored: () => true },
   );
   expect(reads).toMatchObject({ inputs: [], outside: [] });
   expect(sql.map((text) => text.sql)).toEqual(["SELECT * FROM raw"]);
});
