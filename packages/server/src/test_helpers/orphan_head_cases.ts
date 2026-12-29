// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `drop-storage-materialized-table` for an extract's head table: dropped once
 * no generation of its address is left, refused while one is. Real builds
 * and drops, over the lake a spec opens: a catalog in a DuckDB file
 * (drop_orphan_head.spec.ts) or in Postgres
 * (tests/integration/extracts/extract_build_mark.integration.spec.ts), where
 * a build can also commit during the drop.
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import {
   MaterializationConflictError,
   MaterializedTableDropRefusedError,
   TableNotFoundError,
} from "../errors";
import { headTableName } from "../service/materialization/run/extract_catalog";
import { IsolatedSessionConnection } from "../service/materialization/run/materialization_build_session";
import { Reclaimer } from "../service/materialization/run/reclaimer";
import { ownedTableComment } from "../service/materialization/run/table_ownership";
import type { Materialization } from "../storage/DatabaseInterface";
import { ADDRESS, buildIn } from "./extract_build_mark_cases";
import type { MovableLake } from "./extract_lake";

const HEAD = headTableName(ADDRESS);

/** A run of the package whose manifest names `table`, in destination `lake`. */
function run(table: string, status = "MANIFEST_FILE_READY"): Materialization {
   return {
      id: "1",
      environmentId: "env-1",
      packageName: "pkg",
      version: null,
      status,
      manifest: {
         entries: {
            a: {
               sourceEntityId: ADDRESS,
               physicalTableName: table,
               storageDestinationName: "lake",
            },
         },
      },
      metadata: { mode: "auto" },
      createdAt: new Date(0),
   } as unknown as Materialization;
}

export function orphanHeadCases(
   open: () => Promise<MovableLake>,
   /** Whether two sessions can write the catalog at once. */
   twoWriters: boolean,
): void {
   let lake: MovableLake;
   beforeEach(async () => {
      lake = await open();
   });
   afterEach(() => lake.restore());

   const environment = {
      getEnvironmentName: () => "e1",
      getLoadedPackages: () => [],
      getVersionService: () => null,
      getStorageDestination: () => lake.destination,
      getEnvironmentPath: () => lake.environmentPath,
      registeredManifests: async () => [],
      readRegisteredManifest: async () => ({
         tableNameManifest: {},
         extractEntries: {},
      }),
   };
   /** The package's table lock, as one server holds it. */
   let last: Promise<unknown> = Promise.resolve();
   const withTableLock = <T>(_: string, __: string, fn: () => Promise<T>) => {
      const next = last.then(fn, fn);
      last = next.catch(() => undefined);
      return next;
   };
   /** The drop, for package `e1/pkg` with `runs`. */
   const drop = (runs: Materialization[] = [], table = HEAD) =>
      new Reclaimer({
         repository: () =>
            ({
               listMaterializations: async () => runs,
               listVersionsByEnvironment: async () => [],
            }) as never,
         host: {} as never,
         lifecycle: {} as never,
         dropManifestEntries: async () => [],
         withTableLock,
      }).dropDestinationTable({
         environment: environment as never,
         environmentId: "env-1",
         packageName: "pkg",
         destinationName: "lake",
         physicalTableName: table,
      });
   const refusal = (p: Promise<unknown>): Promise<Error> =>
      p.then(
         (answer) => {
            throw new Error(`expected a refusal, got ${answer}`);
         },
         (error: Error) => error,
      );
   const inUse = async (p: Promise<unknown>) => {
      const error = await refusal(p);
      expect(error).toBeInstanceOf(MaterializedTableDropRefusedError);
      expect((error as MaterializedTableDropRefusedError).reason).toBe(
         "TABLE_IN_USE",
      );
      return error.message;
   };
   const tables = async () =>
      (
         await lake.query(
            "SELECT table_name AS t FROM duckdb_tables() WHERE database_name = 'lake' ORDER BY 1",
         )
      ).map((r) => String(r.t));
   /** A head table as a build leaves it, with `comment`. */
   const makeHead = (comment?: string) =>
      lake.query(
         `CREATE TABLE lake.main.${HEAD} AS SELECT 1::BIGINT AS generation`,
         ...(comment
            ? [`COMMENT ON TABLE lake.main.${HEAD} IS '${comment}'`]
            : []),
      );

   it("is refused TABLE_IN_USE while a generation is left, then dropped, and the next build makes it again", async () => {
      await buildIn(lake, 1, 1);
      expect(await inUse(drop())).toContain(`'${ADDRESS}__g1'`);
      expect(await tables()).toEqual([`${ADDRESS}__g1`, HEAD]);
      await lake.query(`DROP TABLE lake.main.${ADDRESS}__g1`);
      expect(await drop([], HEAD.toUpperCase())).toBe("dropped");
      expect(await tables()).toEqual([]);
      await buildIn(lake, 2, 2);
      expect(await tables()).toEqual([`${ADDRESS}__g2`, HEAD]);
   });

   it("counts only its own address's generations", async () => {
      await makeHead(ownedTableComment("e1/pkg"));
      const others = [
         "orders__x0123456789abcdee__g1",
         `more_${ADDRESS}__g1`,
         `${ADDRESS}__g1_copy`,
      ];
      await lake.query(
         ...others.map((t) => `CREATE TABLE lake.main.${t} AS SELECT 1 AS x`),
      );
      expect(await drop()).toBe("dropped");
      expect((await tables()).sort()).toEqual(others.sort());
   });

   it("answers a head already gone as dropped while a run record names its address, else 404", async () => {
      expect(await drop([run(`${ADDRESS}__g1`)])).toBe("absent");
      expect(await refusal(drop())).toBeInstanceOf(TableNotFoundError);
   });

   it("404s one that another package marked, or that nothing marks or records", async () => {
      await makeHead();
      expect(await refusal(drop())).toBeInstanceOf(TableNotFoundError);
      await lake.query(
         `COMMENT ON TABLE lake.main.${HEAD} IS '${ownedTableComment("e1/other")}'`,
      );
      expect(await refusal(drop([run(`${ADDRESS}__g1`)]))).toBeInstanceOf(
         TableNotFoundError,
      );
      expect(await tables()).toEqual([HEAD]);
   });

   it("404s one whose mark this release cannot read, whatever a run records", async () => {
      await makeHead(`${ownedTableComment("e1/pkg")} later=1`);
      expect(await refusal(drop([run(`${ADDRESS}__g1`)]))).toBeInstanceOf(
         TableNotFoundError,
      );
      expect(await tables()).toEqual([HEAD]);
   });

   it("drops an earlier release's, with no mark, by the record of a run that failed", async () => {
      await makeHead();
      expect(await drop([run(`${ADDRESS}__g1`, "FAILED")])).toBe("dropped");
      expect(await tables()).toEqual([]);
   });

   it("drops an earlier release's, with no mark, by a run record of its address", async () => {
      await makeHead();
      expect(
         await refusal(drop([run("orders__x0123456789abcdee__g1")])),
      ).toBeInstanceOf(TableNotFoundError);
      expect(await drop([run(`${ADDRESS}__g1`)])).toBe("dropped");
      expect(await tables()).toEqual([]);
   });

   it("is refused while a run of the package is active", async () => {
      await makeHead(ownedTableComment("e1/pkg"));
      expect(
         await refusal(drop([run(`${ADDRESS}__g1`, "BUILDING")])),
      ).toBeInstanceOf(MaterializationConflictError);
      expect(await tables()).toEqual([HEAD]);
   });

   it("two drops at once: it goes once", async () => {
      await makeHead(ownedTableComment("e1/pkg"));
      const runs = [run(`${ADDRESS}__g1`)];
      const answers = await Promise.all([drop(runs), drop(runs)]);
      expect(answers.sort()).toEqual(["absent", "dropped"]);
      expect(await tables()).toEqual([]);
   });

   /** Run `other` once, after a drop's check has passed and before its drop. */
   const during = async (
      other: () => Promise<unknown>,
      act: () => Promise<void>,
   ) => {
      const proto = IsolatedSessionConnection.prototype;
      const own = Object.getOwnPropertyDescriptor(proto, "runSQL");
      const original = proto.runSQL;
      let ran = 0;
      proto.runSQL = async function (
         this: IsolatedSessionConnection,
         ...args: Parameters<typeof original>
      ) {
         if (/^DROP TABLE .*__head/.test(args[0]) && ran++ === 0) await other();
         return original.apply(this, args);
      } as typeof original;
      try {
         await act();
         expect(ran).toBeGreaterThan(0);
      } finally {
         if (own) Object.defineProperty(proto, "runSQL", own);
         else delete (proto as { runSQL?: unknown }).runSQL;
      }
   };

   it.if(twoWriters)(
      "a build that commits during the drop keeps its head table",
      async () => {
         await makeHead(ownedTableComment("e1/pkg"));
         await during(
            () => buildIn(lake, 1, 1),
            async () => {
               expect(await inUse(drop())).toContain(`'${ADDRESS}__g1'`);
            },
         );
         expect(await tables()).toEqual([`${ADDRESS}__g1`, HEAD]);
         await buildIn(lake, 2, 2);
      },
   );

   it.if(twoWriters)(
      "another server's drop that commits first leaves this one with nothing to drop",
      async () => {
         await makeHead(ownedTableComment("e1/pkg"));
         await during(
            () => lake.query(`DROP TABLE lake.main.${HEAD}`),
            async () => {
               expect(await drop([run(`${ADDRESS}__g1`)])).toBe("absent");
            },
         );
         expect(await tables()).toEqual([]);
      },
   );
}
