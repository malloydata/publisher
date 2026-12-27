// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { ConnectionService } from "./connections";
import * as sharing from "../service/duckdb/duckdb_instance_sharing";
import { Environment } from "../service/environment/environment";
import { EnvironmentStore } from "../service/server_root/environment_store";
import { installSettings } from "../test_helpers/settings_env";
import { parseEnvironmentName } from "../service/core/identity";
import { startedStore } from "../test_helpers/started_store";

/**
 * A deleted DuckDB connection's database that could not be moved aside (an
 * open file on Windows) was moved only by the next open of its path, a record
 * kept in process memory. A restart before that open lost it, and the startup
 * sweep of `.retired/` then forgot the move: a connection recreated under the
 * name opened the deleted database. The move is now recorded in its
 * `.retired/` entry before it is tried, kept until it is done, and finished at
 * startup before any connection is built.
 */

const ENV = "duck_pending_env";
let root: string;
let store: EnvironmentStore | undefined;
let restoreSettings: (() => void) | undefined;
const created: Environment[] = [];

beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "duck-pending-move-")),
   );
   fs.mkdirSync(path.join(root, "server"));
   restoreSettings = installSettings({
      cwd: path.join(root, "server"),
      env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
   }).restore;
});

afterEach(async () => {
   for (const env of created.splice(0)) {
      await env.closeAllConnections().catch(() => {});
   }
   if (store) {
      for (const env of store.getLoadedEnvironments()) {
         await env.closeAllConnections();
      }
      await (
         store as unknown as { storageManager: { close(): Promise<void> } }
      ).storageManager.close();
      store = undefined;
   }
   restoreSettings?.();
   restoreSettings = undefined;
   fs.rmSync(root, { recursive: true, force: true });
});

const duck = (name: string) =>
   ({
      name,
      type: "duckdb",
      duckdbConnection: { setupSQL: "SELECT 1" },
   }) as never;

async function tableCount(
   env: Environment,
   connection: string,
   table: string,
): Promise<number> {
   const c = await env.getMalloyConnection(connection);
   const result = await c.runSQL(
      `SELECT count(*) AS n FROM information_schema.tables WHERE table_name = '${table}'`,
   );
   return Number((result.rows[0] as { n: unknown }).n);
}

describe("a deleted DuckDB file's move a previous run did not finish", () => {
   it("is finished at startup, so a connection of that name opens empty", async () => {
      const dir = path.join(root, "env");
      fs.mkdirSync(dir);
      // What the previous run left: the deleted database at its path, and
      // the record of its unfinished move.
      const previous = await Environment.create(ENV, dir, [duck("x")]);
      const deleted = await previous.getMalloyConnection("x");
      await deleted.runSQL("CREATE TABLE deleted_data AS SELECT 42 AS v");
      await deleted.runSQL("CHECKPOINT");
      await previous.closeAllConnections();
      const entry = path.join(dir, ".retired", "x.duckdb-previous-run");
      fs.mkdirSync(entry, { recursive: true });
      fs.writeFileSync(
         path.join(entry, "pending-move.json"),
         JSON.stringify({ files: ["x.duckdb", "x.duckdb.wal"] }),
      );

      const env = await Environment.create(ENV, dir, [duck("x")]);
      created.push(env);
      expect(await tableCount(env, "x", "deleted_data")).toBe(0);
      expect(fs.existsSync(entry)).toBe(false);
   });

   it("keeps the record of a move that has not happened when the deleted generation is released", async () => {
      store = startedStore(new EnvironmentStore(path.join(root, "server")));
      await store.finishedInitialization;
      await store.addEnvironment({
         name: ENV,
         connections: [duck("x")],
      } as never);
      const env = await store.getEnvironment(parseEnvironmentName(ENV));
      const dir = (env as unknown as { environmentPath: string })
         .environmentPath;
      const live = await env.getMalloyConnection("x");
      await live.runSQL("CREATE TABLE deleted_data AS SELECT 42 AS v");

      // An open file that cannot be renamed, as on Windows.
      const rename = fs.promises.rename.bind(fs.promises);
      const refuse = spyOn(fs.promises, "rename").mockImplementation(
         async (from, to) => {
            if (String(from).endsWith(`${path.sep}x.duckdb`)) {
               throw Object.assign(new Error("EBUSY: resource busy"), {
                  code: "EBUSY",
               });
            }
            return rename(from, to);
         },
      );
      try {
         await new ConnectionService(store).deleteConnection(ENV, "x");
         await (
            env as unknown as {
               releaseAllRetiredConnectionGenerations(): Promise<void>;
            }
         ).releaseAllRetiredConnectionGenerations();
      } finally {
         refuse.mockRestore();
      }

      const retired = path.join(dir, ".retired");
      const pending = fs
         .readdirSync(retired)
         .filter((entry) =>
            fs.existsSync(path.join(retired, entry, "pending-move.json")),
         );
      expect(pending).toHaveLength(1);
      expect(fs.existsSync(path.join(dir, "x.duckdb"))).toBe(true);
   });

   it("keeps a readable record when a retry's write of it stops part-way", async () => {
      const dir = path.join(root, "env");
      fs.mkdirSync(dir);
      fs.writeFileSync(path.join(dir, "x.duckdb"), "deleted");
      const entry = path.join(dir, ".retired", "x.duckdb-previous-run");
      fs.mkdirSync(entry, { recursive: true });
      const marker = path.join(entry, "pending-move.json");
      fs.writeFileSync(
         marker,
         JSON.stringify({ files: ["x.duckdb", "x.duckdb.wal"] }),
      );
      // The file cannot be moved (an open file on Windows), and the
      // retry's write of the record stops after truncating what it writes.
      const rename = fs.promises.rename.bind(fs.promises);
      const writeFile = fs.promises.writeFile.bind(fs.promises);
      const open = fs.promises.open.bind(fs.promises);
      const refuse = spyOn(fs.promises, "rename").mockImplementation(
         async (from, to) => {
            if (String(from).endsWith(`${path.sep}x.duckdb`)) {
               throw Object.assign(new Error("EBUSY"), { code: "EBUSY" });
            }
            return rename(from, to);
         },
      );
      // Whichever way the record is written (a whole-file write, or a file
      // opened for writing), the write truncates the file it writes and stops.
      let stops = 0;
      const stopped = () => {
         stops += 1;
         return Object.assign(new Error("stopped"), { code: "EIO" });
      };
      const stopWrite = spyOn(fs.promises, "writeFile").mockImplementation(
         async (file, ...rest) => {
            if (String(file).includes("pending-move.json")) {
               await writeFile(file, "");
               throw stopped();
            }
            return writeFile(file, ...(rest as [never]));
         },
      );
      const stopOpen = spyOn(fs.promises, "open").mockImplementation((async (
         file: fs.PathLike,
         flags?: string | number,
         ...rest: unknown[]
      ) => {
         if (String(file).includes("pending-move.json") && flags === "w") {
            await writeFile(file as string, "");
            throw stopped();
         }
         return (open as (...a: unknown[]) => unknown)(file, flags, ...rest);
      }) as typeof fs.promises.open);
      let env: Environment | undefined;
      try {
         env = await Environment.create(ENV, dir, []);
         created.push(env);
      } finally {
         stopOpen.mockRestore();
         stopWrite.mockRestore();
         refuse.mockRestore();
      }
      expect(stops).toBeGreaterThan(0);
      expect(JSON.parse(fs.readFileSync(marker, "utf-8"))).toEqual({
         files: ["x.duckdb", "x.duckdb.wal"],
      });
   });

   it("runs the startup's deferred move once when two opens call it together", async () => {
      const dir = path.join(root, "env");
      fs.mkdirSync(dir);
      fs.writeFileSync(path.join(dir, "x.duckdb"), "deleted");
      const entry = path.join(dir, ".retired", "x.duckdb-previous-run");
      fs.mkdirSync(entry, { recursive: true });
      fs.writeFileSync(
         path.join(entry, "pending-move.json"),
         JSON.stringify({ files: ["x.duckdb", "x.duckdb.wal"] }),
      );
      const rename = fs.promises.rename.bind(fs.promises);
      let busy = true;
      let moves = 0;
      const renames = spyOn(fs.promises, "rename").mockImplementation(
         async (from, to) => {
            if (String(from).endsWith(`${path.sep}x.duckdb`)) {
               if (busy) {
                  throw Object.assign(new Error("EBUSY"), { code: "EBUSY" });
               }
               moves += 1;
            }
            return rename(from, to);
         },
      );
      let deferred: (() => Promise<void>) | undefined;
      const realRetire = sharing.retireDuckDBFile;
      const retire = spyOn(sharing, "retireDuckDBFile").mockImplementation(
         async (file, moveAside, owner) => {
            deferred = moveAside;
            return realRetire(file, moveAside, owner);
         },
      );
      try {
         const env = await Environment.create(ENV, dir, []);
         created.push(env);
         expect(deferred).toBeDefined();
         busy = false;
         await Promise.all([deferred!(), deferred!()]);
      } finally {
         retire.mockRestore();
         renames.mockRestore();
      }
      expect(moves).toBe(1);
      expect(fs.existsSync(path.join(dir, "x.duckdb"))).toBe(false);
   });
});
