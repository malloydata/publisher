// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A table read through a connection that cannot be opened says why, at the
 * line that reads it. Malloy asks for a table only once it knows the
 * connection's dialect, so a failed lookup used to surface as the bare
 * "import reference failure", with the reason (an unknown name, a remote
 * Publisher refusing its token) nowhere, not even in the log.
 */

import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import http from "http";
import type { AddressInfo } from "net";
import os from "os";
import path from "path";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../package/load/package_load_pool";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { testFileURL } from "../../test_helpers/test_file_url";
import { MalloyError } from "@malloydata/malloy";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { Environment } from "../environment/environment";
import { explainUnresolvedTables } from "./unresolved_table_problem";

const ORDERS = `
source: orders is bq_demo.table('bigquery-public-data.thelook_ecommerce.orders') extend { primary_key: order_id }
`;
const UNKNOWN = `source: other is nosuch_connection.table('x.y')\n`;

const BARE = "import reference failure";

/** A remote Publisher that answers every request with `status`. */
function refusingRemote(status: number): http.Server {
   return http.createServer((req, res) => {
      req.resume();
      res.statusCode = status;
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ code: status, message: "refused" }));
   });
}

async function listen(server: http.Server): Promise<number> {
   await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
   return (server.address() as AddressInfo).port;
}

function proxy(port: number, name = "bq_demo") {
   return {
      name,
      type: "publisher" as const,
      publisherConnection: {
         connectionUri: `http://127.0.0.1:${port}/api/v0/environments/e/connections/${name}`,
         accessToken: "not-a-real-token",
      },
   };
}

type Problem = { message: string; code?: string; at?: unknown };

describe("a package load whose connection cannot be opened", () => {
   let pool: PackageLoadPool;
   let restore: () => void;
   const servers: http.Server[] = [];
   const dirs: string[] = [];

   beforeAll(() => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_PROXY_CONNECTIONS: "true" },
      }).restore;
      pool = new PackageLoadPool(1);
   });

   afterEach(() => {
      for (const dir of dirs.splice(0)) {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   afterAll(async () => {
      await pool.shutdown();
      await __setPackageLoadPoolForTests(null);
      await Promise.all(
         servers.map(
            (server) =>
               new Promise<void>((resolve) => server.close(() => resolve())),
         ),
      );
      restore();
   });

   /** Load a package holding `model` against an environment of `connections`. */
   async function loadProblems(
      model: string,
      remoteStatus: number,
   ): Promise<{ problems: Problem[]; message: string }> {
      const server = refusingRemote(remoteStatus);
      servers.push(server);
      const port = await listen(server);
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "unresolved-table-"));
      dirs.push(dir);
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({ name: "pkg", description: "test package" }),
      );
      fs.writeFileSync(path.join(dir, "orders.malloy"), model);
      const config = buildEnvironmentMalloyConfig([proxy(port)], dir);
      try {
         const outcome = await pool.loadPackage({
            packagePath: dir,
            packageName: "pkg",
            environmentName: "env",
            malloyConfig: config.malloyConfig,
            defaultConnectionName: "bq_demo",
         });
         const error = outcome.models[0].compilationError;
         expect(error).toBeDefined();
         return {
            problems: (error!.malloyProblems ?? []) as Problem[],
            message: error!.message,
         };
      } finally {
         await config.releaseConnections().catch(() => {});
      }
   }

   it("says a 401 from the remote Publisher is a refused token, and how to sign in again, as its first error", async () => {
      const { problems, message } = await loadProblems(ORDERS, 401);
      expect(problems[0].code).toBe("failed-to-fetch-table-schema");
      expect(problems[0].message).toBe(
         `Connection "bq_demo": the remote Publisher refused this connection's access token (HTTP 401). ` +
            `For a Credible connection, your Credible sign-in has expired. ` +
            "Fix: run `cred login`; a running `cred dev` hands this server the new token within a minute, otherwise restart `cred dev`.",
      );
      // The log line carries the same text, and the token appears nowhere.
      expect(message).toContain("(HTTP 401)");
      expect(message).not.toContain(BARE);
      expect(JSON.stringify(problems)).not.toContain("not-a-real-token");
      expect(message).not.toContain("not-a-real-token");
   });

   it("says a 403 is a token not allowed to use the connection, not an expired one", async () => {
      const { problems } = await loadProblems(ORDERS, 403);
      expect(problems[0].message).toContain("(HTTP 403)");
      expect(problems[0].message).toContain("does not allow");
      expect(problems[0].message).not.toContain("expired");
   });

   it("passes any other refusal through as the lookup's own error rather than the bare text", async () => {
      const { problems } = await loadProblems(ORDERS, 500);
      expect(problems[0].code).toBe("failed-to-fetch-table-schema");
      expect(problems[0].message).not.toBe(BARE);
      expect(problems[0].message).toContain("500");
   });

   it("names an unreachable remote by the driver's reason, with the token masked", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "unresolved-table-"));
      dirs.push(dir);
      fs.writeFileSync(
         path.join(dir, "publisher.json"),
         JSON.stringify({ name: "pkg", description: "test package" }),
      );
      fs.writeFileSync(path.join(dir, "orders.malloy"), ORDERS);
      // Port 1 refuses every connection.
      const config = buildEnvironmentMalloyConfig([proxy(1)], dir);
      try {
         const outcome = await pool.loadPackage({
            packagePath: dir,
            packageName: "pkg",
            environmentName: "env",
            malloyConfig: config.malloyConfig,
            defaultConnectionName: "bq_demo",
         });
         const error = outcome.models[0].compilationError!;
         const problems = (error.malloyProblems ?? []) as Problem[];
         expect(problems[0].code).toBe("failed-to-fetch-table-schema");
         expect(problems[0].message).toContain("ECONNREFUSED");
         expect(error.message).not.toContain(BARE);
         expect(error.message).not.toContain("not-a-real-token");
      } finally {
         await config.releaseConnections().catch(() => {});
      }
   });

   it("names a connection the environment does not have, and the ones it does", async () => {
      const { problems } = await loadProblems(UNKNOWN, 200);
      expect(problems).toHaveLength(1);
      expect(problems[0].code).toBe("failed-to-fetch-table-schema");
      expect(problems[0].message).toBe(
         `No connection named "nosuch_connection" found in config; the connections configured here are "bq_demo", and each package's own "duckdb"`,
      );
   });
});

describe("compile_model at scope append over a saved model whose connection does not exist", () => {
   let rootDir: string;
   let env: Environment;

   beforeAll(async () => {
      rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "unresolved-append-"));
      const envPath = path.join(rootDir, "env");
      fs.mkdirSync(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      // The package's other model compiles; the one appended to does not.
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            "ok.malloy": `source: ok_source is duckdb.sql("select 1 as id")\n`,
         }),
      );
      fs.writeFileSync(path.join(envPath, "pkg", "broken.malloy"), UNKNOWN);
   });

   afterAll(() => {
      fs.rmSync(rootDir, { recursive: true, force: true });
   });

   it("names it in the refusal of the base", async () => {
      let message = "";
      try {
         await env.compileSource(
            "pkg",
            "broken.malloy",
            "source: more is other extend { dimension: two is 2 }\n",
            false,
            undefined,
            "append",
         );
      } catch (error) {
         message = (error as Error).message;
      }
      expect(message).toContain(
         `No connection named "nosuch_connection" found in config`,
      );
      expect(message).not.toContain(BARE);
   });
});

describe("compile_model on a model whose connection does not exist", () => {
   let rootDir: string;
   let env: Environment;

   beforeAll(async () => {
      rootDir = fs.mkdtempSync(path.join(os.tmpdir(), "unresolved-compile-"));
      const envPath = path.join(rootDir, "env");
      fs.mkdirSync(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
      await env.installPackage("pkg", async (stagingPath) =>
         writePackageFiles(stagingPath, {
            "base.malloy": `source: base_source is duckdb.sql("select 1 as id")\n`,
         }),
      );
   });

   afterAll(() => {
      fs.rmSync(rootDir, { recursive: true, force: true });
   });

   for (const scope of ["file", "package"] as const) {
      it(`names it at scope "${scope}"`, async () => {
         const result = await env.compileSource(
            "pkg",
            "base.malloy",
            UNKNOWN,
            false,
            undefined,
            scope,
         );
         const errors = result.problems.filter((p) => p.severity === "error");
         expect(errors).toHaveLength(1);
         expect(errors[0].message).toStartWith(
            `No connection named "nosuch_connection" found in config`,
         );
      });
   }
});

describe("the lookup's error, as the caller reads it", () => {
   const url = testFileURL("pkg", "orders.malloy");
   const text = "source: orders is bq_demo.table('t')\n";
   const unresolved = () =>
      new MalloyError(`Error(s) compiling model:\nline 1: ${BARE}`, [
         {
            message: BARE,
            code: "failed-to-fetch-table-schema",
            severity: "error",
            at: {
               url,
               range: {
                  start: { line: 0, character: 18 },
                  end: { line: 0, character: 36 },
               },
            },
         },
      ]);
   // Built at run time, so no token-shaped literal sits in source for a
   // secret scanner to report: three base64url parts, the first two JSON,
   // as a JWT is.
   const part = (value: object) =>
      Buffer.from(JSON.stringify(value)).toString("base64url");
   const jwt = [
      part({ alg: "HS256" }),
      part({ sub: "alice" }),
      part({ sig: "signature-value" }),
   ].join(".");

   it("puts the explanation on the table's own line when another problem carries the same fallback text", async () => {
      const at = (line: number) => ({
         url,
         range: {
            start: { line, character: 18 },
            end: { line, character: 36 },
         },
      });
      const twoLines =
         "source: imported is other_model\nsource: orders is bq_demo.table('t')\n";
      const error = new MalloyError(
         `Error(s) compiling model:\nline 1: ${BARE}\nline 2: ${BARE}`,
         [
            {
               message: BARE,
               code: "import-error",
               severity: "error",
               at: at(0),
            },
            {
               message: BARE,
               code: "failed-to-fetch-table-schema",
               severity: "error",
               at: at(1),
            },
         ],
      );
      const explained = (await explainUnresolvedTables(
         error,
         async () => {
            throw new Error("the remote is down");
         },
         (u) => (u === url ? twoLines : undefined),
      )) as MalloyError;
      expect(explained.message).toBe(
         `Error(s) compiling model:\nline 1: ${BARE}\nline 2: the remote is down`,
      );
      expect(explained.problems[0].message).toBe(BARE);
      expect(explained.problems[1].message).toBe("the remote is down");
   });

   it("reads the connection on a line with an emoji before it", async () => {
      const line = "/* \u{1F4C8} */ source: orders is bq_demo.table('t')";
      const from = line.indexOf("bq_demo") - 1;
      const asked: string[] = [];
      await explainUnresolvedTables(
         new MalloyError(BARE, [
            {
               message: BARE,
               code: "failed-to-fetch-table-schema",
               severity: "error",
               at: {
                  url,
                  range: {
                     start: { line: 0, character: from },
                     end: { line: 0, character: from + 18 },
                  },
               },
            },
         ]),
         async (name) => {
            asked.push(name);
         },
         () => line,
      );
      expect(asked).toEqual(["bq_demo"]);
   });

   for (const [what, quoted] of [
      ["a bearer header", `Authorization: Bearer ${jwt}`],
      ["a bare JWT", `token ${jwt} was refused`],
      ["an accessToken key", `{"accessToken":"${jwt}"}`],
      ["a password in a URL", "https://alice:s3cr3t@remote.example/api"],
   ] as const) {
      it(`masks ${what}`, async () => {
         const explained = (await explainUnresolvedTables(
            unresolved(),
            async () => {
               throw new Error(`lookup failed: ${quoted}`);
            },
            (u) => (u === url ? text : undefined),
         )) as MalloyError;
         const shown = explained.problems[0].message + explained.message;
         expect(shown).toContain("lookup failed");
         expect(shown).not.toContain(jwt);
         expect(shown).not.toContain("s3cr3t");
      });
   }
});
