// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { buildEnvironmentMalloyConfig } from "../../../src/service/connections/connection";
import { isInstanceLocked } from "../../../src/service/duckdb/duckdb_lockdown";
import { startStubS3, type StubS3 } from "../../../src/test_helpers/stub_s3";

/**
 * Cloud storage over HTTPS, read through a locked connection. An S3 endpoint
 * on loopback stands in for the bucket, with a certificate only the bundle
 * `SSL_CERT_FILE` names vouches for: a read that answers has opened that
 * bundle after the lock and verified the server against it.
 */

// Looked up first: spawning an absent executable throws, which would fail the file's collection.
const hasOpenssl =
   process.platform !== "win32" &&
   Bun.which("openssl") !== null &&
   Bun.spawnSync(["openssl", "version"]).exitCode === 0;

describe.skipIf(!hasOpenssl)("cloud storage over HTTPS", () => {
   let root: string;
   let storage: StubS3;
   const saved = process.env.SSL_CERT_FILE;

   /** A self-signed certificate for the loopback address, in a directory of its own. */
   function certificate(name: string): { key: string; cert: string } {
      const dir = path.join(root, name);
      fs.mkdirSync(dir);
      const key = path.join(dir, "key.pem");
      const cert = path.join(dir, "cert.pem");
      const made = Bun.spawnSync([
         "openssl",
         "req",
         "-x509",
         "-newkey",
         "rsa:2048",
         "-nodes",
         "-keyout",
         key,
         "-out",
         cert,
         "-days",
         "2",
         "-subj",
         "/CN=127.0.0.1",
         "-addext",
         "subjectAltName=IP:127.0.0.1",
      ]);
      expect(made.exitCode).toBe(0);
      return { key, cert };
   }

   /** Run `use` on a locked connection with the bucket attached, `bundle` being the host's CA bundle. */
   async function withBucket<T>(
      bundle: string,
      use: (connection: DuckDBConnection) => Promise<T>,
   ): Promise<T> {
      process.env.SSL_CERT_FILE = bundle;
      const environment = buildEnvironmentMalloyConfig(
         [
            {
               name: "lake_files",
               type: "duckdb",
               duckdbConnection: {
                  attachedDatabases: [
                     {
                        name: "bucket",
                        type: "s3",
                        s3Connection: {
                           accessKeyId: "key",
                           secretAccessKey: "secret",
                           endpoint: `https://${storage.endpoint}`,
                        },
                     },
                  ],
               },
            },
         ],
         fs.mkdtempSync(path.join(root, "env-")),
         false,
      );
      try {
         const connection =
            (await environment.malloyConfig.connections.lookupConnection(
               "lake_files",
            )) as DuckDBConnection;
         expect(isInstanceLocked(connection)).toBe(true);
         return await use(connection);
      } finally {
         await environment.releaseConnections();
      }
   }

   const readNames = async (connection: DuckDBConnection) =>
      (await connection.runSQL("SELECT name FROM 's3://bucket/people.csv'"))
         .rows;

   let trusted: { key: string; cert: string };

   beforeAll(async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "cloud-tls-")),
      );
      trusted = certificate("trusted");
      storage = await startStubS3(
         { "/bucket/people.csv": Buffer.from("id,name\n1,ada\n2,grace\n") },
         {
            key: fs.readFileSync(trusted.key, "utf8"),
            cert: fs.readFileSync(trusted.cert, "utf8"),
         },
      );
   });

   afterAll(async () => {
      if (saved === undefined) delete process.env.SSL_CERT_FILE;
      else process.env.SSL_CERT_FILE = saved;
      await storage?.close();
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("reads an attached bucket, and no file beside the CA bundle", async () => {
      await withBucket(trusted.cert, async (connection) => {
         expect(await readNames(connection)).toEqual([
            { name: "ada" },
            { name: "grace" },
         ]);
         for (const file of [trusted.key, `${path.dirname(trusted.cert)}/*`]) {
            await expect(
               connection.runSQL(`SELECT * FROM read_text('${file}')`),
            ).rejects.toThrow("disabled by configuration");
         }
      });
   });

   it("still refuses a server the CA bundle does not vouch for", async () => {
      await withBucket(certificate("other").cert, async (connection) => {
         await expect(readNames(connection)).rejects.toThrow(
            /SSL peer certificate/,
         );
      });
   });
});
