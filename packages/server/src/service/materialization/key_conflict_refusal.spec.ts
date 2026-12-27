// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Two sources with the same SQL share one Malloy build key, so the build
// manifest files one table under it. When the pin resolves their tables in
// conflict (bound to different tables, or one bound and one refused), the
// filed manifest gives the key to neither, and a routed run whose compile
// looks it up is refused before any statement runs, rather than reading one
// source's table for the other. A run that never reads the key is
// answered.

import { describe, expect, it } from "bun:test";
import {
   BadRequestError,
   internalErrorToHttpError,
   SourceRefusedError,
} from "../../errors";
import { classifyToolError } from "../../mcp/handler_utils";
import { ModelServing, type ModelServingHost } from "../query/model_serving";
import { makeSnapshot, pin, type RefusingTable } from "./domain/binding";
import type { BuildManifest, FreshnessManifest } from "./domain/types";
import type { Answer } from "./serve/leg";

const NOW = new Date();
const KEYS = { a1: "K", a2: "K" };

const entry = (table: string) => ({
   tableName: table,
   dataAsOf: new Date(NOW.getTime() - 60_000).toISOString(),
   freshnessWindowSeconds: 3600,
});

const refusing: RefusingTable = {
   sourceName: "twin",
   sourceIDs: ["twin@m"],
   built: false,
};

interface Guard {
   assertNoKeyConflict(
      ctx: unknown,
      args: {
         pinned: unknown;
         prepared: unknown;
         answer: Answer;
         governed: unknown;
         viewManifest: BuildManifest | undefined;
      },
   ): Promise<void>;
}

const serving = () =>
   new ModelServing({
      packageName: "p",
      modelPath: "m.malloy",
      // No gate reads a given here.
      governor: { unboundGateDenial: () => undefined },
   } as unknown as ModelServingHost) as unknown as Guard;

/** A rollup answer, keyed under K when `keyedTo` names its table. */
function rollupAnswer(keyedTo?: string): Answer {
   return {
      leg: "rollup",
      considered: [],
      answer: {
         runnable: {},
         tablesRead: undefined,
         shapeBindings: [],
         virtualMap: undefined,
         graftScope: undefined,
         ...(keyedTo
            ? { keyedTable: { tableId: keyedTo, compilerKey: "K" } }
            : {}),
      },
      runFailed: false,
      databaseRead: new Set(),
   } as unknown as Answer;
}

/** A runnable whose compile refuses the caller's given value, as Malloy does. */
function refusingGiven() {
   return {
      runnable: {
         getPreparedResult: async () => {
            throw Object.assign(new Error("min_amount: not a number"), {
               code: "runtime-given-type-mismatch",
            });
         },
      },
   };
}

/** A runnable whose compile looks up the build key `key`, and what it found. */
function compiling(key: string) {
   const found: unknown[] = [];
   return {
      found,
      governed: {
         runnable: {
            getPreparedResult: async (opts: {
               buildManifest: BuildManifest;
            }) => {
               found.push(opts.buildManifest.entries[key]);
               return { sql: "SELECT 1" };
            },
         },
      },
   };
}

async function guard(
   snapshotEntries: Record<string, unknown>,
   answer: Answer,
   lookup: string,
   refused?: ReadonlyMap<string, RefusingTable>,
   keys: Record<string, string> = KEYS,
) {
   const pinned = pin(
      makeSnapshot(
         [],
         snapshotEntries as unknown as FreshnessManifest,
         keys,
         undefined,
         undefined,
         undefined,
         refused,
      ),
      NOW,
   );
   const run = compiling(lookup);
   const outcome = await serving()
      .assertNoKeyConflict(
         { request: {} },
         {
            pinned,
            prepared: { surfaceGivens: undefined },
            answer,
            governed: run.governed,
            viewManifest: undefined,
         },
      )
      .then(
         () => "answered",
         (error: unknown) => error,
      );
   return { outcome, found: run.found };
}

describe("same-SQL sources in conflict are refused", () => {
   it("refuses a run that looks up the shared key of two sources bound to different tables", async () => {
      const { outcome, found } = await guard(
         { a1: entry("t1"), a2: entry("t2") },
         rollupAnswer(),
         "K",
      );
      // The filed manifest gave the key to neither table.
      expect(found).toEqual([undefined]);
      expect(outcome).toBeInstanceOf(SourceRefusedError);
      const refused = outcome as SourceRefusedError;
      expect(refused.finding.code).toBe("load-table-key-conflict");
      expect(refused.finding.message).toContain(
         "Two manifest entries claim the compiler key",
      );
      expect(refused.finding.why).toContain("the host must send one");
      // Still 409 SOURCE_REFUSED, with its own advice, not a build's.
      const http = internalErrorToHttpError(refused, { log: false });
      expect(http.status).toBe(409);
      expect((http.json as { reason?: string }).reason).toBe("SOURCE_REFUSED");
      const advice = classifyToolError(
         "executeQuery",
         "e/p",
         refused,
      ).suggestions.join(" ");
      expect(advice).toContain(
         "two manifest entries claim this table's compiler key; the host must send one",
      );
      expect(advice).not.toContain("once a build of the table is bound");
   });

   it("refuses a run that looks up the shared key of one source bound and one refused", async () => {
      const { outcome } = await guard(
         { a1: entry("t1") },
         rollupAnswer(),
         "K",
         new Map([["a2", refusing]]),
      );
      expect(outcome).toBeInstanceOf(SourceRefusedError);
      expect((outcome as SourceRefusedError).sourceName).toBe("twin");
      expect((outcome as SourceRefusedError).finding.code).toBe(
         "load-table-key-conflict",
      );
   });

   it("answers a run whose own table claims the shared key", async () => {
      const { outcome, found } = await guard(
         { a1: entry("t1"), a2: entry("t2") },
         rollupAnswer("a2"),
         "K",
      );
      expect(outcome).toBe("answered");
      // Not compiled again: the key is decided.
      expect(found).toEqual([]);
   });

   it("answers a run that never looks the shared key up", async () => {
      const { outcome } = await guard(
         { a1: entry("t1"), a2: entry("t2") },
         rollupAnswer(),
         "other",
      );
      expect(outcome).toBe("answered");
   });

   it("files and answers one source bound beside a live one, as before", async () => {
      const { outcome, found } = await guard(
         { a1: entry("t1") },
         rollupAnswer(),
         "K",
      );
      expect(outcome).toBe("answered");
      // No conflict: no second compile.
      expect(found).toEqual([]);
   });

   it("answers the address-keeper's own query, at a key that is its table's address", async () => {
      // One source of the build keeps its address, which is Malloy's key K;
      // its twin a2, placed apart, is filed under K. A query on the
      // address-keeper reads K as its own table: answered, as before. A twin
      // reached by K reads that table too, as it always has.
      const { outcome, found } = await guard(
         { K: entry("t1"), a2: entry("t2") },
         rollupAnswer(),
         "K",
         undefined,
         { a2: "K" },
      );
      expect(outcome).toBe("answered");
      expect(found).toEqual([]);
   });

   it("answers a given that does not bind as the run would, not as a conflict", async () => {
      const pinned = pin(
         makeSnapshot(
            [],
            {
               a1: entry("t1"),
               a2: entry("t2"),
            } as unknown as FreshnessManifest,
            KEYS,
         ),
         NOW,
      );
      const outcome = await serving()
         .assertNoKeyConflict(
            { request: {}, startTime: 0 },
            {
               pinned,
               prepared: { surfaceGivens: { min_amount: "not-a-number" } },
               answer: rollupAnswer(),
               governed: refusingGiven(),
               viewManifest: undefined,
            },
         )
         .then(
            () => "answered",
            (error: unknown) => error,
         );
      expect(outcome).toBeInstanceOf(BadRequestError);
      expect((outcome as Error).message).toContain("min_amount");
   });
});

describe("a build's route over stored tables files a key in conflict in plan order", () => {
   it("reads its upstream's table through the shared key, and names it among its reads", async () => {
      const found: unknown[] = [];
      const runnable = {
         getPreparedQuery: async () => ({}),
         getPreparedResult: async (opts: { buildManifest: BuildManifest }) => {
            found.push(opts.buildManifest.entries.K);
            return {
               sql: "SELECT 1",
               connectionName: "warehouse",
               resultExplore: { allFields: [] },
            };
         },
      };
      // A leg that answers over the pinned manifest, keying no table of
      // its own: its compile reaches the upstream through Malloy's key.
      const leg = {
         kind: "rollup",
         applies: () => true,
         attempt: async () => ({
            runnable,
            tablesRead: undefined,
            shapeBindings: [],
            virtualMap: undefined,
            graftScope: undefined,
         }),
      };
      const host = {
         factsFor: () => undefined,
         packageName: "p",
         modelPath: "m.malloy",
         compilationError: () => undefined,
         modelMaterializer: () => ({ loadQuery: () => runnable }),
         ensureSharedQueryModel: async () => {},
         withoutPreaggregateEntries: (m: unknown) => m,
         governor: {
            governBuild: async (args: { runnable: unknown }) => args.runnable,
         },
      };
      const pinned = pin(
         makeSnapshot(
            [],
            {
               a1: entry("t1"),
               a2: entry("t2"),
            } as unknown as FreshnessManifest,
            KEYS,
         ),
         NOW,
      );
      const routed = await (
         new ModelServing(host as unknown as ModelServingHost) as unknown as {
            compileStoredRoute(
               q: string,
               p: unknown,
               legs: unknown[],
            ): Promise<{ sql?: string; reads?: ReadonlySet<string> }>;
         }
      ).compileStoredRoute("run: a1_source -> { aggregate: n }", pinned, [leg]);
      // As every build upstream's compile: the first in plan order fills K.
      expect(found).toEqual([expect.objectContaining({ tableName: "t1" })]);
      expect(routed.sql).toBe("SELECT 1");
      expect([...(routed.reads ?? [])]).toEqual(["a1"]);
   });
});
