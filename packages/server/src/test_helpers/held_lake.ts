// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { spyOn } from "bun:test";
import { DUCKLAKE } from "../service/connections/types/ducklake";
import { fileLake } from "./extract_lake";
import { type HeldServer, heldServer } from "./held_server";

/** A {@link HeldServer} with a managed connection, `lake`, which extracts can name. */
export type HeldLake = HeldServer;

/**
 * The managed connection has a catalog in memory: that an extract is declared is
 * enough for these specs, and no copy of one is read.
 */
export async function heldLake(
   around?: Parameters<typeof heldServer>[0],
   told?: Parameters<typeof heldServer>[1],
   connections: NonNullable<Parameters<typeof heldServer>[2]> = [],
): Promise<HeldLake> {
   const lake = await fileLake();
   const attach = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      async (session, alias) => {
         await session.runSQL(`ATTACH IF NOT EXISTS ':memory:' AS "${alias}"`);
         // What a managed catalog answers, for a text that is read there.
         await session.runSQL(
            `CREATE MACRO IF NOT EXISTS "${alias}".current_snapshot() AS TABLE SELECT 0 AS id`,
         );
         return true;
      },
   );
   const stand = await heldServer(around, told, [
      { ...lake.destination, managed: true } as never,
      ...connections,
   ]);
   const { environment } = stand.server;
   await environment.update({
      storageDestinations: [
         {
            ...lake.destination,
            ducklakeConnection: {
               ...lake.destination.ducklakeConnection!,
               destinationSchema: "extracts",
            },
         },
      ],
   });
   // An extract reads no DuckDB connection that has `setupSQL`, which these have.
   const own = environment.extractEnvironment();
   const extracts = spyOn(environment, "extractEnvironment").mockReturnValue({
      ...own,
      connections: () =>
         own.connections!().map((each) =>
            each.type === "duckdb" ? { ...each, duckdbConnection: {} } : each,
         ),
   });
   return {
      ...stand,
      async close() {
         await stand.close();
         for (const spy of [attach, extracts]) spy.mockRestore();
         lake.restore();
      },
   };
}
