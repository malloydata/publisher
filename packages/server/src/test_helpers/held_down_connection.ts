// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { expect } from "bun:test";
import * as path from "path";
import {
   deadInstanceClosed,
   installDuckDBHardClose,
} from "../service/duckdb/duckdb_hard_close";
import {
   type DuckDBIsolationScope,
   installDuckDBInstanceSharing,
   withDuckDBIsolationScope,
} from "../service/duckdb/duckdb_instance_sharing";
import { installDuckDBStatementGate } from "../service/duckdb/duckdb_statement_gate";
import { kill } from "./duckdb_fatal_fake";

type Handle = {
   run(sql: string): Promise<unknown>;
   disconnectSync(): void;
};

/**
 * Hold a connection down for good by a death: a fatal error invalidates its
 * file-backed instance and its handle fails to disconnect, so the instance's
 * native state is unknown, Publisher abandons it, and the file stays refused
 * until a restart. `scope` is the
 * isolation scope the connection opens in (none: built outside any scope);
 * `name` is its connection name.
 */
export async function holdDownConnection(
   dir: string,
   name: string,
   scope?: DuckDBIsolationScope,
) {
   // In connection.ts's order: the statement gate replaces runSQLStream rather
   // than wrapping it, so a hard close installed before it stops counting
   // streams for the rest of the process.
   installDuckDBInstanceSharing();
   installDuckDBStatementGate();
   installDuckDBHardClose();
   const file = path.join(dir, `${name}.duckdb`);
   const build = () => new DuckDBConnection({ name, databasePath: file });
   /** `current` says whether the generation building the wrapper still serves, as an environment's does. */
   const open = (current?: () => boolean) =>
      scope
         ? withDuckDBIsolationScope(
              current ? { ...scope, current } : scope,
              build,
           )
         : build();
   const connection = open();
   await connection.runSQL("SELECT 1");
   const shareKey = (connection as unknown as { shareKey: string }).shareKey;
   const dead = DuckDBConnection.activeDBs[shareKey];
   const handle = (connection as unknown as { connection: Handle }).connection;
   const run = handle.run.bind(handle);
   // A handle that fails to disconnect leaves its dead instance's native state unknown, so it is abandoned.
   const disconnect = handle.disconnectSync.bind(handle);
   handle.disconnectSync = () => {
      throw new Error("disconnect failed");
   };
   await kill(connection);
   expect(await deadInstanceClosed(dead)).toBe("abandoned");
   return {
      /** Another wrapper of the same connection on the same file, refused while it is held down. */
      open,
      /** No real invalidation happened, so the abandoned instance can be freed. */
      release() {
         handle.run = run;
         disconnect();
         dead.instance.closeSync();
      },
   };
}
