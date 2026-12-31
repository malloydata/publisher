#!/usr/bin/env bun
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Writes publisher-<release>.db.gz for a release from before projects became
// environments (0.0.195, the last one: #696 renamed them in 0.0.196). Such a
// release has no --config flag and names its API `/projects`, so the store is
// built by running that release's own server and populating it over its API:
// a Postgres connection (never connected to) and a local package.
//
//   bun tests/fixtures/stores/generate_projects_store.ts [release]   # from packages/server
//
// Needs network once, to `npm install` the release into a scratch directory.
// The specs that read the fixture run offline.

import { DuckDBInstance } from "@duckdb/node-api";
import { execFileSync } from "child_process";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";

const release = process.argv[2] ?? "0.0.195";
const work = fs.mkdtempSync(path.join(os.tmpdir(), "projects-store-"));

async function main(): Promise<void> {
   const install = path.join(work, "install");
   fs.mkdirSync(install);
   execFileSync("npm", ["init", "-y"], { cwd: install, stdio: "ignore" });
   execFileSync("npm", ["install", `@malloy-publisher/server@${release}`], {
      cwd: install,
      stdio: "inherit",
   });
   const entry = path.join(
      install,
      "node_modules/@malloy-publisher/server/dist/server.mjs",
   );

   const pkgDir = path.join(work, "apipkg");
   fs.mkdirSync(pkgDir);
   fs.writeFileSync(
      path.join(pkgDir, "publisher.json"),
      JSON.stringify({ name: "apipkg", description: "fixture package" }),
   );
   fs.writeFileSync(path.join(pkgDir, "data.csv"), "answer\n1\n2\n");
   fs.writeFileSync(
      path.join(pkgDir, "model.malloy"),
      "source: numbers is duckdb.table('data.csv')\n",
   );

   const root = path.join(work, "root");
   fs.mkdirSync(root);
   const port = 40000 + Math.floor(Math.random() * 10000);
   const mcpPort = port + 1;
   const proc = Bun.spawn(
      [
         "node",
         entry,
         "--server_root",
         root,
         "--port",
         String(port),
         "--mcp_port",
         String(mcpPort),
         "--init",
      ],
      {
         cwd: work,
         env: { ...process.env, NODE_ENV: "production" },
         stdout: "inherit",
         stderr: "inherit",
      },
   );
   const base = `http://127.0.0.1:${port}`;
   try {
      for (let i = 0; ; i++) {
         if (i > 300) throw new Error("the release did not start");
         const up = await fetch(`${base}/api/v0/projects`).then(
            (r) => r.ok,
            () => false,
         );
         if (up) break;
         await Bun.sleep(200);
      }
      const post = async (url: string, body: unknown) => {
         const r = await fetch(`${base}${url}`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(body),
         });
         if (!r.ok) throw new Error(`${url}: ${r.status} ${await r.text()}`);
      };
      await post("/api/v0/projects", {
         name: "apiproj",
         packages: [],
         connections: [
            {
               name: "apipg",
               type: "postgres",
               postgresConnection: {
                  host: "127.0.0.1",
                  port: 9,
                  databaseName: "fixture",
                  userName: "fixture",
                  password: "fixture",
               },
            },
         ],
      });
      await post("/api/v0/projects/apiproj/packages", {
         name: "apipkg",
         location: pkgDir,
      });
   } finally {
      proc.kill("SIGTERM");
      await proc.exited;
   }

   // The release leaves its rows in publisher.db.wal; replaying and
   // checkpointing folds them into the one file the fixture keeps.
   const instance = await DuckDBInstance.create(
      path.join(root, "publisher.db"),
   );
   const connection = await instance.connect();
   await connection.run("CHECKPOINT");
   connection.closeSync();
   instance.closeSync();
   const db = fs.readFileSync(path.join(root, "publisher.db"));
   const out = path.resolve(import.meta.dir, `publisher-${release}.db.gz`);
   fs.writeFileSync(out, Bun.gzipSync(db));
   console.log(`wrote ${out}`);
}

try {
   await main();
} finally {
   fs.rmSync(work, { recursive: true, force: true });
}
