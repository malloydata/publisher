// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A reclaim drops a run's table only after its ownership probe has read
 * that no other package has marked the table since. The probe runs on the
 * connection's catalog connection, which can be busy or refusing while the
 * writable connection is not, so a probe that cannot be read keeps the
 * table and leaves its drop owed for a later sweep: the table may be
 * another package's by now.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { Connection as MalloyConnection } from "@malloydata/malloy";
import * as sinon from "sinon";
import { logger } from "../../../logger";
import { Reclaimer } from "./reclaimer";

let quiet: sinon.SinonStub[] = [];
beforeEach(() => {
   quiet = [sinon.stub(logger, "warn"), sinon.stub(logger, "info")];
});
afterEach(() => {
   for (const stub of quiet) stub.restore();
});

describe("a reclaim whose ownership probe cannot be read", () => {
   it("drops nothing and returns the entry as owed", async () => {
      const statements: string[] = [];
      const connection = {
         dialectName: "standardsql",
         runSQL: async (sql: string) => {
            statements.push(sql);
            if (!sql.startsWith("DROP")) {
               throw new Error("catalog connection busy");
            }
            return { rows: [] };
         },
      } as unknown as MalloyConnection;
      const reclaimer = new Reclaimer({
         repository: () => ({ listMaterializations: async () => [] }) as never,
         host: {} as never,
         lifecycle: {} as never,
         dropManifestEntries: async () => [],
      });
      const environment = {
         getEnvironmentName: () => "env",
         getEnvironmentPath: () => "/nonexistent",
         getApiConnection: () => ({}),
      } as never;
      const entry = {
         sourceEntityId: "s",
         physicalTableName: "ds.t",
         connectionName: "bq",
      } as never;
      const skipped: unknown[] = [];
      const owed = await reclaimer.dropManifestEntries(
         environment,
         "env",
         "pkg",
         "run-1",
         "reclaim",
         [entry],
         new Set(),
         async () => connection,
         skipped as never,
      );
      expect(statements.length).toBeGreaterThan(0);
      expect(statements.some((s) => s.startsWith("DROP"))).toBe(false);
      expect(owed).toEqual([entry]);
      expect(skipped).toEqual([]);
      expect(
         quiet[0]
            .getCalls()
            .some((c) =>
               String(c.args[0]).includes("ownership could not be read"),
            ),
      ).toBe(true);
   });
   it("drops nothing when reaching the table's site fails before the probe runs", async () => {
      // The first reach (the ownership probe's) fails; a later one, the
      // drop's, would succeed and drop a table whose ownership was never read.
      const statements: string[] = [];
      const connection = {
         dialectName: "standardsql",
         runSQL: async (sql: string) => {
            statements.push(sql);
            return { rows: [] };
         },
      } as unknown as MalloyConnection;
      let reaches = 0;
      const reclaimer = new Reclaimer({
         repository: () => ({ listMaterializations: async () => [] }) as never,
         host: {} as never,
         lifecycle: {} as never,
         dropManifestEntries: async () => [],
      });
      const environment = {
         getEnvironmentName: () => "env",
         getEnvironmentPath: () => "/nonexistent",
         getApiConnection: () => ({}),
      } as never;
      const entry = {
         sourceEntityId: "s",
         physicalTableName: "ds.t",
         connectionName: "bq",
      } as never;
      const owed = await reclaimer.dropManifestEntries(
         environment,
         "env",
         "pkg",
         "run-1",
         "reclaim",
         [entry],
         new Set(),
         async () => {
            reaches++;
            if (reaches === 1) throw new Error("session would not open");
            return connection;
         },
      );
      expect(statements.some((s) => s.startsWith("DROP"))).toBe(false);
      expect(owed).toEqual([entry]);
   });
   for (const written of [false, true]) {
      it(`${written ? "drops the run's own table" : "keeps a table the run never wrote"} when the first reach finds its dataset gone`, async () => {
         const statements: string[] = [];
         const connection = {
            dialectName: "standardsql",
            runSQL: async (sql: string) => {
               statements.push(sql);
               return { rows: [] };
            },
         } as unknown as MalloyConnection;
         let reaches = 0;
         const reclaimer = new Reclaimer({
            repository: () =>
               ({ listMaterializations: async () => [] }) as never,
            host: {} as never,
            lifecycle: {} as never,
            dropManifestEntries: async () => [],
         });
         const environment = {
            getEnvironmentName: () => "env",
            getEnvironmentPath: () => "/nonexistent",
            getApiConnection: () => ({}),
         } as never;
         const entry = {
            sourceEntityId: "s",
            physicalTableName: "ds.t",
            connectionName: "bq",
         } as never;
         const owed = await reclaimer.dropManifestEntries(
            environment,
            "env",
            "pkg",
            "run-1",
            "reclaim",
            [entry],
            new Set(),
            async () => {
               reaches++;
               if (reaches === 1) {
                  throw new Error("Not found: Dataset proj:ds was not found");
               }
               return connection;
            },
            undefined,
            false,
            undefined,
            false,
            new Set(written ? [] : [entry]),
         );
         expect(statements.some((sql) => sql.startsWith("DROP"))).toBe(written);
         expect(owed).toEqual([]);
      });
   }
});
