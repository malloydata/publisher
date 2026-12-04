// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { MalloyConfig } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { ConnectionNotFoundError } from "../errors";
import {
   compileOnlyDestinationConfig,
   STORAGE_DESTINATION_DIALECT,
} from "./connection";
import { DECLARABLE_STORAGE_DESTINATION_TYPES } from "./connection_config";

function configThatThrows(error: Error): MalloyConfig {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => ({
      lookupConnection: async () => {
         throw error;
      },
   }));
   return config;
}

describe("compileOnlyDestinationConfig", () => {
   it("compiles a stand-in against the dialect of the one destination type a host may declare", () => {
      // A proxy destination's stand-in takes STORAGE_DESTINATION_DIALECT
      // without asking the host what the proxy points at, which holds only
      // while DuckLake (DuckDB's dialect) is the one declarable type. Widening
      // the set means a proxy must answer with its remote's dialect instead.
      expect([...DECLARABLE_STORAGE_DESTINATION_TYPES]).toEqual(["ducklake"]);
      expect(STORAGE_DESTINATION_DIALECT).toBe("duckdb");
   });

   it("answers a destination it cannot reach with its dialect, and refuses to run SQL on it", async () => {
      const config = compileOnlyDestinationConfig(
         configThatThrows(
            new Error(
               'Existing DuckLake at metadata catalog "postgres:…" does not exist - and creating a new DuckLake is explicitly disabled',
            ),
         ),
      );
      const connection = await config.connections.lookupConnection("lake");
      expect(connection.dialectName).toBe(STORAGE_DESTINATION_DIALECT);
      expect(() => connection.runSQL("SELECT 1")).toThrow(
         /compiles against its dialect only.*does not exist/,
      );
   });

   it("lets any other lookup failure through, so the preview never predicts serving from a broken destination", async () => {
      for (const message of [
         'IO Error: Unable to connect to Postgres at "host=catalog": connection refused',
         "password authentication failed for user",
         'Cannot open file "/data/lake.ducklake": Permission denied',
      ]) {
         const config = compileOnlyDestinationConfig(
            configThatThrows(new Error(message)),
         );
         await expect(
            config.connections.lookupConnection("lake"),
         ).rejects.toThrow(message);
      }
   });

   it("still refuses a name the base config does not hold", async () => {
      const config = compileOnlyDestinationConfig(
         configThatThrows(new ConnectionNotFoundError("no lake here")),
      );
      await expect(
         config.connections.lookupConnection("lake"),
      ).rejects.toBeInstanceOf(ConnectionNotFoundError);
   });

   it("leaves a destination no config declares unknown", async () => {
      const config = compileOnlyDestinationConfig(
         configThatThrows(
            new Error('No connection named "lake" found in config'),
         ),
      );
      await expect(config.connections.lookupConnection("lake")).rejects.toThrow(
         /No connection named/,
      );
   });

   it("answers a named proxy destination with the stand-in, without looking it up", async () => {
      let looked = 0;
      const base = new MalloyConfig({ connections: {} });
      base.wrapConnections(() => ({
         lookupConnection: async () => {
            looked++;
            throw new ConnectionNotFoundError("never a connection here");
         },
      }));
      const config = compileOnlyDestinationConfig(base, {
         standIns: new Set(["host_lake"]),
      });
      const connection = await config.connections.lookupConnection("host_lake");
      expect(connection.dialectName).toBe(STORAGE_DESTINATION_DIALECT);
      expect(looked).toBe(0);
      expect(() => connection.runSQL("SELECT 1")).toThrow(
         /host_lake compiles against its dialect only.*proxy/,
      );
      // A name outside the set is still looked up, and still unknown.
      await expect(
         config.connections.lookupConnection("other"),
      ).rejects.toBeInstanceOf(ConnectionNotFoundError);
      expect(looked).toBe(1);
   });

   it("hands back the real connection when the lookup succeeds", async () => {
      const real = { name: "lake", dialectName: "duckdb" };
      const base = new MalloyConfig({ connections: {} });
      base.wrapConnections(() => ({
         lookupConnection: async () => real as never,
      }));
      expect(
         await compileOnlyDestinationConfig(base).connections.lookupConnection(
            "lake",
         ),
      ).toBe(real as never);
   });
});
