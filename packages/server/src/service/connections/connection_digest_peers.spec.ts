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
import { components } from "../../api";
import { buildEnvironmentMalloyConfig } from "./connection";
import {
   digestPeersOf,
   digestSharedConnections,
   digestSharedConnectionsOf,
   FINGERPRINT_FAMILY,
   recordDigestConnections,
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

   it("pairs two MotherDuck connections on one database, whatever their tokens, without opening either", async () => {
      expect(
         await peersAmong([
            {
               name: "a",
               type: "motherduck",
               motherduckConnection: { database: "db", accessToken: "t1" },
            },
            {
               name: "b",
               type: "motherduck",
               motherduckConnection: { database: "db", accessToken: "t2" },
            },
            {
               name: "c",
               type: "motherduck",
               motherduckConnection: { database: "other", accessToken: "t1" },
            },
         ]),
      ).toEqual(["a", "b"]);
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

   it("fails closed only for the connections an unread digest could collide with", async () => {
      const { peers, complete } = await digestPeersOf([
         { name: "a", family: "duckdb", digest: async () => "d1" },
         {
            name: "b",
            family: "duckdb",
            digest: async () => {
               throw new Error("unresolvable");
            },
         },
         { name: "f", family: FINGERPRINT_FAMILY, digest: async () => "fp" },
         { name: "p", family: "postgres", digest: async () => "p1" },
      ]);
      expect(complete).toBe(false);
      expect(["a", "b", "f", "p"].filter((n) => peers.has(n))).toEqual([
         "a",
         "b",
         "f",
      ]);
      // Peers only for want of a reading: a refusal for them is retryable.
      expect(peers.unread?.("a")).toBe(true);
      expect(peers.unread?.("p") ?? false).toBe(false);
   });

   it("times a digest read out", async () => {
      const started = Date.now();
      const { peers } = await digestPeersOf(
         [
            {
               name: "slow",
               family: "duckdb",
               digest: () => new Promise(() => {}),
            },
            { name: "p", family: "postgres", digest: async () => "p1" },
         ],
         50,
      );
      expect(Date.now() - started).toBeLessThan(2_000);
      expect(peers.has("slow")).toBe(true);
      expect(peers.has("p")).toBe(false);
   });

   it("keeps no failed reading: the next read reads again", async () => {
      let fail = true;
      const config = new Config({ connections: {} }) as MalloyConfig;
      recordDigestConnections(config, [
         {
            name: "a",
            family: "duckdb",
            digest: async () => {
               if (fail) throw new Error("not yet");
               return "d1";
            },
         },
         { name: "b", family: "duckdb", digest: async () => "d2" },
      ]);
      expect((await digestSharedConnections(config)).has("b")).toBe(true);
      fail = false;
      expect((await digestSharedConnections(config)).has("b")).toBe(false);
      expect(digestSharedConnectionsOf(config).has("b")).toBe(false);
   });

   it("neither stalls nor fails closed for the environment on an unused DuckDB that attaches an unreachable host", async () => {
      const started = Date.now();
      const peers = await peersAmong([
         {
            name: "unused",
            type: "duckdb",
            duckdbConnection: {
               attachedDatabases: [
                  {
                     name: "remote",
                     type: "postgres",
                     postgresConnection: {
                        host: "10.255.255.1",
                        port: 5432,
                        databaseName: "x",
                        userName: "u",
                        password: "p",
                     },
                  },
               ],
            },
         },
         {
            name: "pg",
            type: "postgres",
            postgresConnection: { host: "h", databaseName: "d" },
         },
      ]);
      expect(Date.now() - started).toBeLessThan(5_000);
      expect(peers).toEqual([]);
   });

   it("neither stalls nor fails closed for the environment on an unused MotherDuck with a bogus token", async () => {
      const started = Date.now();
      const peers = await peersAmong([
         {
            name: "md",
            type: "motherduck",
            motherduckConnection: { database: "db", accessToken: "bogus" },
         },
         {
            name: "pg",
            type: "postgres",
            postgresConnection: { host: "h", databaseName: "d" },
         },
      ]);
      expect(Date.now() - started).toBeLessThan(5_000);
      expect(peers).toEqual([]);
   });

   it("fails closed for a config it was never told the connections of", async () => {
      const unrecorded = new Config({ connections: {} }) as MalloyConfig;
      expect(digestSharedConnectionsOf(unrecorded).has("x")).toBe(true);
      expect((await digestSharedConnections(unrecorded)).has("x")).toBe(true);
      expect(digestSharedConnectionsOf(undefined).has("x")).toBe(true);
   });
});
