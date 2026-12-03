// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which connections may share a digest is read from each connection's own
 * `getDigest()`, as builds and serves resolve it, never from its settings:
 * a driver hashes what it chooses. Fail closed when a digest cannot be read
 * or a config was never recorded.
 */

import { describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import type { MalloyConfig } from "@malloydata/malloy";
import { MalloyConfig as Config } from "@malloydata/malloy";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { components } from "../api";
import { buildEnvironmentMalloyConfig } from "./connection";
import {
   digestPeersOf,
   digestSharedConnections,
   digestSharedConnectionsOf,
} from "./connection_digest_peers";

type ApiConnection = components["schemas"]["Connection"];

/** The names among `connections` that `digestSharedConnections` pairs. */
async function peersAmong(connections: ApiConnection[]): Promise<string[]> {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "digest-peers-"));
   const config = buildEnvironmentMalloyConfig(connections, dir);
   try {
      const peers = await digestSharedConnections(config.malloyConfig);
      return connections.map((c) => c.name!).filter((n) => peers.has(n));
   } finally {
      await config.releaseConnections();
      fs.rmSync(dir, { recursive: true, force: true });
   }
}

const KEY = (projectId: string, email: string) =>
   JSON.stringify({
      type: "service_account",
      project_id: projectId,
      client_email: email,
      private_key:
         "-----BEGIN PRIVATE KEY-----\nx\n-----END PRIVATE KEY-----\n",
   });

describe("connections that may share a digest", () => {
   it("pairs two BigQuery connections whose keys name one project, with no default project set", async () => {
      expect(
         await peersAmong([
            {
               name: "a",
               type: "bigquery",
               bigqueryConnection: {
                  serviceAccountKeyJson: KEY("p", "a@p.iam"),
               },
            },
            {
               name: "b",
               type: "bigquery",
               bigqueryConnection: {
                  serviceAccountKeyJson: KEY("p", "b@p.iam"),
               },
            },
            {
               name: "c",
               type: "bigquery",
               bigqueryConnection: {
                  serviceAccountKeyJson: KEY("q", "c@q.iam"),
               },
            },
         ]),
      ).toEqual(["a", "b"]);
   });

   it("pairs two MotherDuck connections on one database, whatever their tokens", async () => {
      // Read offline from the driver's own digest: a MotherDuck lookup opens
      // the network database, which this spec does not reach (and an
      // unreachable one fails closed, every connection a peer).
      const motherduck = (database: string, token: string) =>
         new DuckDBConnection({
            name: "md",
            databasePath: `md:${database}?attach_mode=single`,
            motherDuckToken: token,
         } as never);
      const connections: Record<string, DuckDBConnection> = {
         a: motherduck("db", "t1"),
         b: motherduck("db", "t2"),
         c: motherduck("other", "t1"),
      };
      const peers = await digestPeersOf(Object.keys(connections), async (n) =>
         connections[n].getDigest(),
      );
      expect(["a", "b", "c"].filter((n) => peers.has(n))).toEqual(["a", "b"]);
   });

   it("pairs two Trino connections whose servers normalize alike", async () => {
      expect(
         await peersAmong([
            {
               name: "a",
               type: "trino",
               trinoConnection: {
                  server: "http://trino.example.com",
                  port: 8080,
                  catalog: "c",
                  schema: "s",
                  user: "u",
               },
            },
            {
               name: "b",
               type: "trino",
               trinoConnection: {
                  server: "http://trino.example.com:8080",
                  port: 8080,
                  catalog: "c",
                  schema: "s",
                  user: "u",
               },
            },
            {
               name: "c",
               type: "trino",
               trinoConnection: {
                  server: "http://trino.example.com",
                  port: 8080,
                  catalog: "other",
                  schema: "s",
                  user: "u",
               },
            },
         ]),
      ).toEqual(["a", "b"]);
   });

   it("pairs two Postgres connections whose built connection strings agree, and not two that differ", async () => {
      const pg = (name: string, host: string): ApiConnection => ({
         name,
         type: "postgres",
         postgresConnection: {
            host,
            port: 5432,
            databaseName: "d",
            userName: "u",
            password: name,
         },
      });
      expect(
         await peersAmong([pg("a", "h1"), pg("b", "h1"), pg("c", "h2")]),
      ).toEqual(["a", "b"]);
   });

   it("pairs connections with one fingerprint, whatever they are", async () => {
      expect(
         await peersAmong([
            {
               name: "a",
               type: "postgres",
               fingerprint: "fp",
               postgresConnection: { host: "h1", databaseName: "d" },
            },
            {
               name: "b",
               type: "postgres",
               fingerprint: "fp",
               postgresConnection: { host: "h2", databaseName: "d" },
            },
         ]),
      ).toEqual(["a", "b"]);
   });

   it("fails closed: a digest that cannot be read makes every connection a peer", async () => {
      const peers = await digestPeersOf(["a", "b"], async (name) => {
         if (name === "b") throw new Error("unresolvable");
         return "d1";
      });
      expect(peers.has("a")).toBe(true);
      expect(peers.has("anything")).toBe(true);
   });

   it("fails closed for a config it was never told the connections of", async () => {
      const unrecorded = new Config({ connections: {} }) as MalloyConfig;
      expect(digestSharedConnectionsOf(unrecorded).has("x")).toBe(true);
      expect((await digestSharedConnections(unrecorded)).has("x")).toBe(true);
      expect(digestSharedConnectionsOf(undefined).has("x")).toBe(true);
   });
});
