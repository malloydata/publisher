// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { MySQLConnection } from "@malloydata/db-mysql";
import { makeDigest } from "@malloydata/malloy";
import type { components } from "../../../api";
import type { ConnectionOrigin } from "../../../config";
import { installSettings } from "../../../test_helpers/settings_env";
import {
   buildEnvironmentMalloyConfig,
   connectionDigestReaders,
} from "../connection";
import { assembleEnvironmentConnections } from "../connection_config";

/**
 * Every MySQL session clears NO_BACKSLASH_ESCAPES, whatever the server's
 * default sql_mode: each way a MySQL connection is built carries the setup,
 * and the connection the lookups serve (queries, the package-load worker's
 * relayed reads, introspection, builds, extracts, connection tests) runs it.
 * The digest, and so every stored table's address, stays as it was.
 */

type ApiConnection = components["schemas"]["Connection"];

const SETUP =
   "SET SESSION sql_mode=(SELECT REPLACE(@@sql_mode,'NO_BACKSLASH_ESCAPES',''))";

const MYSQL: ApiConnection = {
   name: "my",
   type: "mysql",
   mysqlConnection: {
      host: "my.example.invalid",
      port: 3306,
      database: "sales",
      user: "reader",
      password: "madeup-pw-77",
   },
};

let restoreSettings: () => void;
beforeAll(() => {
   restoreSettings = installSettings().restore;
});
afterAll(() => restoreSettings());

describe("a MySQL session uses standard backslash escaping", () => {
   it("carries the setup on every origin, with or without a config", () => {
      const origins: ConnectionOrigin[] = ["connection", "storage-destination"];
      for (const origin of origins) {
         for (const connection of [MYSQL, { name: "my", type: "mysql" }]) {
            const entry = assembleEnvironmentConnections(
               [connection as ApiConnection],
               "/env",
               origin,
            ).pojo.connections["my"] as { setupSQL?: unknown };
            expect({ origin, setupSQL: entry.setupSQL }).toEqual({
               origin,
               setupSQL: SETUP,
            });
         }
      }
   });

   it("runs it on the connection the environment serves", async () => {
      const environment = buildEnvironmentMalloyConfig([MYSQL], "/env");
      try {
         const connection =
            await environment.malloyConfig.connections.lookupConnection("my");
         expect(connection).toBeInstanceOf(MySQLConnection);
         // The driver runs config.setupSQL each time it opens a session.
         expect(
            (connection as unknown as { config: { setupSQL?: string } }).config
               .setupSQL,
         ).toBe(SETUP);
      } finally {
         await environment.releaseConnections();
      }
   });

   it("keeps the digest it had without the setup", async () => {
      const assembled = assembleEnvironmentConnections([MYSQL], "/env");
      const [reader] = connectionDigestReaders(assembled, "/env");
      expect(await reader.digest()).toBe(
         makeDigest(
            "mysql",
            "my.example.invalid",
            "3306",
            "reader",
            "sales",
            undefined,
         ),
      );
      const environment = buildEnvironmentMalloyConfig([MYSQL], "/env");
      try {
         const connection =
            await environment.malloyConfig.connections.lookupConnection("my");
         expect(await connection.getDigest()).toBe(await reader.digest());
      } finally {
         await environment.releaseConnections();
      }
   });
});
