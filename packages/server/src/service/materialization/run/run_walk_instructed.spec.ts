// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { beforeEach, describe, expect, it } from "bun:test";
import * as sinon from "sinon";
import { BuildCancelledError } from "../domain/build_cancelled";
import {
   BuildRunFailedError,
   failedRunManifestOf,
} from "./build_failure_class";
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
      generation: 1,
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

   it("builds an extract independent of a failed stored source, and the run commits with the failure recorded", async () => {
      const log: string[] = [];
      const runSQL = sinon.stub().callsFake(async (sql: string) => {
         if (String(sql).includes("bad_v1")) {
            throw new Error("Permission denied while writing to dataset x");
         }
      });
      const { entries, failures } = await execute({
         compiled: plan(["bad"], runSQL),
         instructions: [instruction("bbad000000000000", "bad_v1")],
         otherBuilders: extractLike([], log),
      });
      // The extract was built, though the run's only stored source failed.
      expect(log.length).toBe(1);
      expect(entries["e__x0"]?.physicalTableName).toBe("e__x0__g1");
      expect(failures["bbad000000000000"]?.reason).toContain(
         "Permission denied",
      );
   });

   it("still fails a run that built nothing of any kind, naming every failure", async () => {
      const runSQL = sinon.stub().callsFake(async (sql: string) => {
         if (String(sql).includes("bad_v1")) {
            throw new Error("Permission denied while writing to dataset x");
         }
      });
      const failing = (): MechanismBuilder[] => [
         {
            mechanism: "extract",
            nodes: () => [{ keys: [extractKey("e")], upstreams: [] }],
            build: async () => undefined,
            built: () => 0,
            entries: () => ({}),
            failures: () => ({
               e__x0: {
                  sourceEntityId: "e__x0",
                  reason: "the origin could not be read",
               } as never,
            }),
         },
      ];
      const err = await execute({
         compiled: plan(["bad"], runSQL),
         instructions: [instruction("bbad000000000000", "bad_v1")],
         otherBuilders: failing,
      }).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(err).toBeInstanceOf(BuildRunFailedError);
      expect(
         Object.keys(failedRunManifestOf(err)?.failures ?? {}).sort(),
      ).toEqual(["bbad000000000000", "e__x0"]);
   });

   it("settles a run cancelled after its stored tables CANCELLED, building no extract", async () => {
      const log: string[] = [];
      const cancel = new AbortController();
      const runSQL = sinon.stub().callsFake(async (sql: string) => {
         // The stop lands as the stored table's build finishes.
         if (String(sql).startsWith("CREATE TABLE")) cancel.abort();
      });
      const err = await execute({
         compiled: plan(["s"], runSQL),
         instructions: [instruction("bs00000000000000", "s_v1")],
         otherBuilders: extractLike([], log),
         signal: cancel.signal,
      }).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(err).toBeInstanceOf(BuildCancelledError);
      expect(log).toEqual([]);
   });

   it("settles a run cancelled during an extract CANCELLED, building the extracts after it no more", async () => {
      const log: string[] = [];
      const cancel = new AbortController();
      const runSQL = sinon.stub().resolves();
      const twoExtracts = (): MechanismBuilder[] => [
         {
            mechanism: "extract",
            nodes: () => [
               { keys: [extractKey("a")], upstreams: [] },
               { keys: [extractKey("b")], upstreams: [] },
            ],
            build: async (node) => {
               log.push(node.keys[0]);
               cancel.abort();
            },
            built: () => log.length,
            entries: () => ({}),
            failures: () => ({}),
         },
      ];
      const err = await execute({
         compiled: plan(["s"], runSQL),
         instructions: [instruction("bs00000000000000", "s_v1")],
         otherBuilders: twoExtracts,
         signal: cancel.signal,
      }).then(
         () => undefined,
         (e: unknown) => e,
      );
      expect(err).toBeInstanceOf(BuildCancelledError);
      expect(log).toEqual([extractKey("a")]);
   });
});
