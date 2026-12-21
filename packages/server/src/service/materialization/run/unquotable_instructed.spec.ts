// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A host-supplied table name its dialect cannot quote, in an instructed run:
 * a seeded upstream's is not bound (warned), and a source instructed to build
 * one is refused alone, permanently, before any warehouse work. The rest of
 * the run goes on.
 */

import type { Connection as MalloyConnection } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as sinon from "sinon";
import { logger } from "../../../logger";
import { createMocks } from "../../../test_helpers/materialization_service_harness";
import {
   fakeSource,
   persistTables,
} from "../../../test_helpers/materialization_test_fixtures";
import type { BuildInstruction } from "../domain/types";
import { fakeContractReads } from "../../../test_helpers/contract_fixture";
import type { StoredSoFar } from "./materialization_instructed_run";
import {
   BuildRunFailedError,
   failedRunManifestOf,
} from "./build_failure_class";
import { extractKey, storedKey, type MechanismBuilder } from "./run_walk";

// Builds over fake connections, which answer no catalog query.
fakeContractReads();

let warn: sinon.SinonStub;
let quiet: sinon.SinonStub[] = [];
beforeEach(() => {
   warn = sinon.stub(logger, "warn");
   quiet = [sinon.stub(logger, "info"), sinon.stub(logger, "error")];
});
afterEach(() => {
   warn.restore();
   for (const stub of quiet) stub.restore();
});

type RunResult = {
   entries: Record<string, { error?: string }>;
   failures?: Record<
      string,
      { sourceName: string; refused?: boolean; retryable?: boolean }
   >;
};

function execute(
   compiled: unknown,
   instructions: BuildInstruction[],
   seed: Record<string, unknown> = {},
): Promise<RunResult> {
   const ctx = createMocks();
   const environment = {
      getApiConnection: () => {
         throw new Error("no connection config in this test");
      },
      getEnvironmentName: () => "env",
      getEnvironmentPath: () => "/tmp/env",
   };
   return (
      ctx.service.collaborators as unknown as {
         executeInstructedBuild: (...args: unknown[]) => Promise<RunResult>;
      }
   ).executeInstructedBuild({
      compiled,
      environment,
      instructions,
      seedEntries: seed,
      signal: new AbortController().signal,
      priorRefusals: [],
      hostInstructed: true,
   });
}

const instruction = (
   sourceEntityId: string,
   physicalTableName: string,
): BuildInstruction => ({
   sourceEntityId,
   materializedTableId: `mt-${sourceEntityId}`,
   generation: 1,
   physicalTableName,
   realization: "COPY",
});

function bigQuery(statements: string[]): MalloyConnection {
   return {
      dialectName: "standardsql",
      runSQL: async (sql: string) => {
         statements.push(sql);
         // No swap was ever cut short here: no backup to find.
         if (/^SELECT 1 FROM .*_o[0-9a-z]+\W* WHERE 1 = 0$/.test(sql)) {
            throw new Error("Not found: Table proj:ds.x_o was not found");
         }
         return { rows: [] };
      },
   } as unknown as MalloyConnection;
}

describe("an unquotable host-supplied name in an instructed run", () => {
   it("does not bind a seeded upstream's, warns, and runs on", async () => {
      const statements: string[] = [];
      const down = fakeSource({
         name: "down",
         annotationFields: { name: "ds.down" },
         sourceEntityId: "bdown1",
         connectionName: "bq",
         dialectName: "standardsql",
      });
      await execute(
         {
            builds: [{ connectionName: "bq", order: ["down"], dependsOn: {} }],
            tables: persistTables({ down }),
            connectionDigests: { bq: "dig" },
            connections: new Map([["bq", bigQuery(statements)]]),
         },
         [instruction("bdown1", "ds.down_v1")],
         {
            up: {
               sourceEntityId: "up",
               physicalTableName: "ds.a\nb",
               connectionName: "bq",
            },
         },
      );
      expect(
         warn
            .getCalls()
            .some((c) =>
               String(c.args[0]).includes("cannot be quoted for its dialect"),
            ),
      ).toBe(true);
      // The run still built its own source.
      expect(statements.some((s) => s.includes("`ds`.`down_v1"))).toBe(true);
   });

   it("refuses a source instructed to build one, alone and permanently, with no warehouse work", async () => {
      const statements: string[] = [];
      const bad = fakeSource({
         name: "bad",
         annotationFields: { name: "ds.bad" },
         sourceEntityId: "bbad1",
         connectionName: "bq",
         dialectName: "standardsql",
      });
      const good = fakeSource({
         name: "good",
         annotationFields: { name: "ds.good" },
         sourceEntityId: "bgood1",
         connectionName: "bq",
         dialectName: "standardsql",
      });
      const result = await execute(
         {
            builds: [
               {
                  connectionName: "bq",
                  order: ["bad", "good"],
                  dependsOn: {},
               },
            ],
            tables: persistTables({ bad, good }),
            connectionDigests: { bq: "dig" },
            connections: new Map([["bq", bigQuery(statements)]]),
         },
         [instruction("bbad1", "ds.a\nb"), instruction("bgood1", "ds.good_v1")],
      );
      expect(statements.some((s) => s.includes("a\nb"))).toBe(false);
      expect(statements.some((s) => s.includes("`ds`.`good_v1"))).toBe(true);
      expect(result.failures?.bbad1).toMatchObject({
         sourceName: "bad",
         refused: true,
         retryable: false,
      });
      expect(result.failures?.bgood1).toBeUndefined();
   });

   it("hides a refused source's seeded table from a reader of another mechanism in the same walk", async () => {
      const statements: string[] = [];
      const bad = fakeSource({
         name: "bad",
         annotationFields: { name: "ds.bad" },
         sourceEntityId: "bbad1",
         connectionName: "bq",
         dialectName: "standardsql",
      });
      const good = fakeSource({
         name: "good",
         annotationFields: { name: "ds.good" },
         sourceEntityId: "bgood1",
         connectionName: "bq",
         dialectName: "standardsql",
      });
      // What an extract over `bad` would read as `bad`'s table.
      const seen: (string | undefined)[] = [];
      const reader = (stored: StoredSoFar): MechanismBuilder[] => [
         {
            mechanism: "extract",
            nodes: () => [
               { keys: [extractKey("e")], upstreams: [storedKey("bad")] },
            ],
            build: async () => {
               seen.push(stored.entries().bbad1?.physicalTableName);
            },
            built: () => 0,
            entries: () => ({}),
            failures: () => ({}),
         },
      ];
      const ctx = createMocks();
      await (
         ctx.service.collaborators as unknown as {
            executeInstructedBuild: (o: unknown) => Promise<RunResult>;
         }
      ).executeInstructedBuild({
         compiled: {
            builds: [
               { connectionName: "bq", order: ["bad", "good"], dependsOn: {} },
            ],
            tables: persistTables({ bad, good }),
            connectionDigests: { bq: "dig" },
            connections: new Map([["bq", bigQuery(statements)]]),
         },
         environment: {
            getApiConnection: () => {
               throw new Error("no connection config in this test");
            },
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => "/tmp/env",
         },
         instructions: [
            instruction("bbad1", "ds.a\nb"),
            instruction("bgood1", "ds.good_v1"),
         ],
         // An earlier build of `bad`, as a host references it.
         seedEntries: {
            bbad1: {
               sourceEntityId: "bbad1",
               physicalTableName: "ds.bad_v0",
               connectionName: "bq",
               builtAt: "2026-12-01T00:00:00.000Z",
            },
         },
         signal: new AbortController().signal,
         priorRefusals: [],
         hostInstructed: true,
         otherBuilders: reader,
      });
      // `bad` was refused in this run: its older table is not offered.
      expect(seen).toEqual([undefined]);
   });

   it("hides the seed of an instructed source the run's plan holds no table for from a reader in the same walk", async () => {
      const statements: string[] = [];
      const good = fakeSource({
         name: "good",
         annotationFields: { name: "ds.good" },
         sourceEntityId: "bgood1",
         connectionName: "bq",
         dialectName: "standardsql",
      });
      const seen: (string | undefined)[] = [];
      const ctx = createMocks();
      await (
         ctx.service.collaborators as unknown as {
            executeInstructedBuild: (o: unknown) => Promise<RunResult>;
         }
      ).executeInstructedBuild({
         compiled: {
            builds: [{ connectionName: "bq", order: ["good"], dependsOn: {} }],
            tables: persistTables({ good }),
            connectionDigests: { bq: "dig" },
            connections: new Map([["bq", bigQuery(statements)]]),
         },
         environment: {
            getApiConnection: () => {
               throw new Error("no connection config in this test");
            },
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => "/tmp/env",
         },
         // `gone` passed the served plan, but the run's plan has no table
         // for it: it builds nothing in this run.
         instructions: [
            instruction("bgone1", "ds.gone_v1"),
            instruction("bgood1", "ds.good_v1"),
         ],
         seedEntries: {
            bgone1: {
               sourceEntityId: "bgone1",
               physicalTableName: "ds.gone_v0",
               connectionName: "bq",
               builtAt: "2026-12-01T00:00:00.000Z",
            },
         },
         signal: new AbortController().signal,
         priorRefusals: [],
         hostInstructed: true,
         otherBuilders: (stored: StoredSoFar): MechanismBuilder[] => [
            {
               mechanism: "extract",
               nodes: () => [{ keys: [extractKey("e")], upstreams: [] }],
               build: async () => {
                  seen.push(stored.entries().bgone1?.physicalTableName);
               },
               built: () => 0,
               entries: () => ({}),
               failures: () => ({}),
            },
         ],
      });
      expect(statements.some((sql) => sql.includes("`ds`.`good_v1"))).toBe(
         true,
      );
      expect(seen).toEqual([undefined]);
   });

   it("keeps a transient extract failure retryable when every stored source was refused", async () => {
      const bad = fakeSource({
         name: "bad",
         annotationFields: { name: "ds.bad" },
         sourceEntityId: "bbad1",
         connectionName: "bq",
         dialectName: "standardsql",
      });
      const ctx = createMocks();
      const err = await (
         ctx.service.collaborators as unknown as {
            executeInstructedBuild: (o: unknown) => Promise<RunResult>;
         }
      )
         .executeInstructedBuild({
            compiled: {
               builds: [
                  { connectionName: "bq", order: ["bad"], dependsOn: {} },
               ],
               tables: persistTables({ bad }),
               connectionDigests: { bq: "dig" },
               connections: new Map([["bq", bigQuery([])]]),
            },
            environment: {
               getApiConnection: () => {
                  throw new Error("no connection config in this test");
               },
               getEnvironmentName: () => "env",
               getEnvironmentPath: () => "/tmp/env",
            },
            instructions: [instruction("bbad1", "ds.a\nb")],
            seedEntries: {},
            signal: new AbortController().signal,
            priorRefusals: [],
            hostInstructed: true,
            otherBuilders: (): MechanismBuilder[] => [
               {
                  mechanism: "extract",
                  nodes: () => [{ keys: [extractKey("e")], upstreams: [] }],
                  build: async () => undefined,
                  built: () => 0,
                  entries: () => ({}),
                  failures: () => ({
                     e__x0: {
                        sourceEntityId: "e__x0",
                        reason: "the origin timed out",
                        retryable: true,
                     } as never,
                  }),
               },
            ],
         })
         .then(
            () => undefined,
            (e: unknown) => e,
         );
      expect(err).toBeInstanceOf(BuildRunFailedError);
      expect((err as BuildRunFailedError).retryable).toBe(true);
      expect(
         Object.keys(failedRunManifestOf(err)?.failures ?? {}).sort(),
      ).toEqual(["bbad1", "e__x0"]);
   });
});
