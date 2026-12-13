// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { beforeEach, describe, expect, it } from "bun:test";
import * as sinon from "sinon";
import type { BuildInstruction, ManifestEntry } from "../domain/types";
import {
   fakeSource,
   persistTables,
} from "../../../test_helpers/materialization_test_fixtures";
import { createMocks } from "../../../test_helpers/materialization_service_harness";
import { fakeContractReads } from "../../../test_helpers/contract_fixture";
import type { StoredSoFar } from "./materialization_instructed_run";
import {
   extractKey,
   storedKey,
   type MechanismBuilder,
   type WalkNode,
} from "./run_walk";

// Builds over fake connections, which answer no catalog query.
fakeContractReads();

/**
 * The run's one walk (run_walk.ts) through InstructedBuild.run: a table of
 * another mechanism is built in the same walk as the stored tables, after
 * every one it reads, over the stored tables built so far.
 */
describe("one walk of a run's tables, whatever their mechanism", () => {
   let ctx: ReturnType<typeof createMocks>;
   beforeEach(() => {
      ctx = createMocks();
   });

   const instruction = (id: string, table: string): BuildInstruction => ({
      sourceEntityId: id,
      materializedTableId: `mt-${table}`,
      physicalTableName: table,
      realization: "COPY",
   });

   /** A plan of stored sources `names`, built on one DuckDB-like connection. */
   function plan(names: string[], runSQL: sinon.SinonStub) {
      const sources = Object.fromEntries(
         names.map((name) => [
            name,
            fakeSource({ name, sourceEntityId: `b${name.padEnd(15, "0")}` }),
         ]),
      );
      return {
         builds: [{ connectionName: "duckdb", order: names, dependsOn: {} }],
         tables: persistTables(sources),
         connectionDigests: { duckdb: "dig" },
         connections: new Map([
            ["duckdb", { runSQL } as unknown as MalloyConnection],
         ]),
      };
   }

   /**
    * A builder of one extract-like node reading `reads`, which records what
    * the walk had built of the stored tables when it ran, and builds.
    */
   function extractLike(
      reads: string[],
      log: string[],
      onBuild: (stored: StoredSoFar) => void = () => undefined,
   ): (stored: StoredSoFar) => MechanismBuilder[] {
      return (stored) => {
         const entries: Record<string, ManifestEntry> = {};
         const node: WalkNode = {
            keys: [extractKey("e")],
            upstreams: reads.map(storedKey),
         };
         return [
            {
               mechanism: "extract",
               nodes: () => [node],
               build: async () => {
                  log.push(
                     `extract saw ${Object.keys(stored.entries()).sort().join(",") || "nothing"}`,
                  );
                  onBuild(stored);
                  entries["e__x0"] = {
                     sourceEntityId: "e__x0",
                     physicalTableName: "e__x0__g1",
                  } as ManifestEntry;
               },
               built: () => Object.keys(entries).length,
               entries: () => entries,
               failures: () => ({}),
            },
         ];
      };
   }

   function execute(options: Record<string, unknown>) {
      return (
         ctx.service.collaborators as unknown as {
            executeInstructedBuild: (o: Record<string, unknown>) => Promise<{
               entries: Record<string, ManifestEntry>;
               failures: Record<string, { reason?: string }>;
            }>;
         }
      ).executeInstructedBuild({
         environment: {
            getApiConnection: () => {
               throw new Error("no connection config in this test");
            },
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => "/tmp/env",
         },
         seedEntries: {},
         signal: new AbortController().signal,
         priorRefusals: [],
         ...options,
      });
   }

   it("builds an extract over a stored table after the stored table this run rebuilt, reading its entry", async () => {
      const log: string[] = [];
      const runSQL = sinon.stub().callsFake(async (sql: string) => {
         if (String(sql).startsWith("CREATE TABLE")) log.push("stored built");
      });
      const { entries } = await execute({
         compiled: plan(["s"], runSQL),
         instructions: [instruction("bs00000000000000", "s_v1")],
         otherBuilders: extractLike(["s"], log),
      });
      expect(log).toEqual(["stored built", "extract saw bs00000000000000"]);
      expect(Object.keys(entries).sort()).toEqual([
         "bs00000000000000",
         "e__x0",
      ]);
   });
});
