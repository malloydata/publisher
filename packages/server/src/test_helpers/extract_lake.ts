// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckLake storage destination on local files for the extract build's
 * specs: the destination is configured as a Postgres-catalog DuckLake, as
 * production's are, and every attach of it is redirected to a DuckDB-file
 * catalog in a temp directory, so a build's whole commit protocol (attach,
 * transaction, tag, head table, snapshots) runs for real with no server.
 * One writer at a time: a DuckDB-file catalog takes one, so a spec that
 * needs two concurrent writers stays in the Postgres integration suite.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { spyOn } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { components } from "../api";
import * as connection from "../service/connections/connection";
import * as lockdown from "../service/duckdb/duckdb_lockdown";
import { tagCommitSql } from "../service/materialization/domain/extract_snapshots";
import { withRolledBackTransaction } from "./rolled_back_transaction";

type ApiConnection = components["schemas"]["Connection"];

export interface FileLake {
   /** The destination's name, and the alias every session attaches it as. */
   name: string;
   destination: ApiConnection;
   environmentPath: string;
   /** Run statements on a session of its own, the catalog attached as `name`. */
   query(...statements: string[]): Promise<Record<string, unknown>[]>;
   /** Commit `statements` as generation `generation` of `address`; the commit's snapshot. */
   commit(
      address: string,
      generation: number,
      ...statements: string[]
   ): Promise<number>;
   restore(): void;
}

export async function fileLake(
   name = "lake",
   /**
    * The catalog's metadata schema: `attached`, the one its tables are
    * kept in; `configured`, the one the destination's config names.
    */
   metadata: { attached?: string; configured?: string } = {},
): Promise<FileLake> {
   const dir = mkdtempSync(join(tmpdir(), "extract-lake-"));
   const data = join(dir, "data");
   mkdirSync(data, { recursive: true });
   const catalogFile = join(dir, "catalog.ducklake");
   const metadataSchema = metadata.attached
      ? `, METADATA_SCHEMA '${metadata.attached}'`
      : "";
   const attach = async (session: DuckDBConnection, alias: string) => {
      await session.runSQL("INSTALL ducklake");
      await session.runSQL("LOAD ducklake");
      await session.runSQL(
         `ATTACH 'ducklake:${catalogFile}' AS "${alias}" (DATA_PATH '${data}/'${metadataSchema})`,
      );
      lockdown.allowForLockdown(session, data);
   };
   const spies = [
      spyOn(connection, "attachDuckLakeReadWrite").mockImplementation(
         async (session, alias) => attach(session, alias),
      ),
      spyOn(connection, "attachDuckLakeReadOnlyIfPresent").mockImplementation(
         async (session, alias) => {
            await attach(session, alias);
            return true;
         },
      ),
   ];
   const destination = {
      name,
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: { host: "h", databaseName: "d", userName: "u" },
            ...(metadata.configured
               ? { metadataSchema: metadata.configured }
               : {}),
         },
         storage: { bucketUrl: `${data}/` },
      },
   } as ApiConnection;
   const onSession = async <T>(
      body: (
         run: (sql: string) => Promise<Record<string, unknown>[]>,
      ) => Promise<T>,
   ): Promise<T> => {
      const s = new DuckDBConnection(`lake_query_${Date.now()}`, ":memory:");
      try {
         await attach(s, name);
         return await body(
            async (sql) =>
               (await s.runSQL(sql, { rowLimit: 1_000_000 })).rows as Record<
                  string,
                  unknown
               >[],
         );
      } finally {
         await s.runSQL(`DETACH "${name}"`).catch(() => undefined);
         await s.close();
      }
   };
   const query = (...statements: string[]) =>
      onSession(async (run) => {
         let rows: Record<string, unknown>[] = [];
         for (const sql of statements) rows = await run(sql);
         return rows;
      });
   const commit: FileLake["commit"] = (address, generation, ...statements) =>
      onSession(async (run) => {
         await withRolledBackTransaction(
            run,
            async () => {
               for (const sql of statements) await run(sql);
               await run(tagCommitSql(name, address, generation));
            },
            { commit: true },
         );
         const [row] = await run(
            `SELECT max(snapshot_id)::BIGINT AS s FROM ducklake_snapshots('${name}')`,
         );
         return Number(row.s);
      });
   return {
      name,
      destination,
      environmentPath: dir,
      query,
      commit,
      restore: () => {
         for (const spy of spies) spy.mockRestore();
         rmSync(dir, { recursive: true, force: true });
      },
   };
}
