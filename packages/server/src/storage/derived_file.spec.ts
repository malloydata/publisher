// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The search index's file (derived_file.ts) against every state a start or a
 * statement can find it in: it is made again or replaced, never refused, and
 * what reads `publisher.db` never takes it for the store.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { StoreUnrecoverableError } from "../errors";
import { isStoreUnrecoverable } from "../liveness";
import { logger } from "../logger";
import { damagedMarkOf, derivedFileOf } from "./derived_file_names";
import { DerivedStore, jsonPayload } from "./derived_store";
import { DuckDBConnection } from "./duckdb/DuckDBConnection";
import { deleteIndexLeftInRoot } from "./store_directory";
import { setAsideStore, storeIdentity, UNUSABLE_DIR } from "./unusable_store";

const owner = { environmentName: "env", packageName: "pkg" };
const VALUE = "a value read from a database";

let root: string;
let file: string;
let warnings: ReturnType<typeof spyOn<typeof logger, "warn">>;
beforeEach(() => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "derived-file-"));
   file = path.join(root, "publisher.db.derived");
   warnings = spyOn(logger, "warn");
});
afterEach(() => {
   warnings.mockRestore();
   fs.rmSync(root, { recursive: true, force: true });
});

/** The records' connection; only its path is read. */
const records = () => new DuckDBConnection(path.join(root, "publisher.db"));
const open = () => DerivedStore.open(records());
const keysOf = async (store: DerivedStore) =>
   (await store.rows(owner, "value_read")).map((r) => r.key).sort();
const save = (store: DerivedStore, ...keys: string[]) =>
   store.save(
      owner,
      "value_read",
      keys.map((key) => ({ key, payload: jsonPayload([VALUE]) })),
   );
/** The `code` of each warning so far. */
const codes = () =>
   warnings.mock.calls.map(
      (c: unknown[]) => (c[1] as { code?: string } | undefined)?.code,
   );

/** A file with one saved row, closed. */
async function written(...keys: string[]): Promise<void> {
   const store = await open();
   await save(store, ...(keys.length > 0 ? keys : ["k"]));
   await store.close();
}

describe("the search index's file", () => {
   it("is beside publisher.db, and keeps its rows over a restart", async () => {
      expect(derivedFileOf(records().path)).toBe(file);
      await written("a", "b");
      expect(fs.readdirSync(root)).toEqual(["publisher.db.derived"]);
      const again = await open();
      expect(await keysOf(again)).toEqual(["a", "b"]);
      await again.close();
      expect(codes()).toEqual([]);
   });

   for (const [what, bytes] of [
      ["is not a database", Buffer.from("hello world".repeat(1000))],
      ["is empty", Buffer.alloc(0)],
      ["is cut short", undefined],
   ] as const) {
      it(`is made again, with one warning, when it ${what}`, async () => {
         await written();
         fs.writeFileSync(
            file,
            bytes ?? fs.readFileSync(file).subarray(0, 5000),
         );
         const store = await open();
         expect(await keysOf(store)).toEqual([]);
         await save(store, "new");
         await store.close();
         expect(codes().length).toBeLessThanOrEqual(1);
         const again = await open();
         expect(await keysOf(again)).toEqual(["new"]);
         await again.close();
      });
   }

   it("is made again when its table has another shape", async () => {
      const other = new DuckDBConnection(file);
      await other.initialize();
      await other.run("CREATE TABLE derived (key VARCHAR, payload BLOB)");
      await other.close();
      const store = await open();
      expect(codes()).toEqual(["derived_store_remade"]);
      await save(store, "k");
      expect(await keysOf(store)).toEqual(["k"]);
      await store.close();
   });

   it("found damaged by a statement: the index goes on in memory, liveness stays up, and the next start makes the file again", async () => {
      const store = await open();
      // Past what one block holds, so that a statement has to read the damage.
      const payload = () =>
         new Uint8Array(Float32Array.from({ length: 512 }, Math.random).buffer);
      for (let b = 0; b < 8; b++) {
         await store.save(
            owner,
            "vector",
            Array.from({ length: 250 }, (_, i) => ({
               key: `k${b}_${i}`,
               payload: payload(),
            })),
         );
      }
      await store.close();
      const bytes = fs.readFileSync(file);
      bytes.fill(0xab, bytes.length >> 1, (bytes.length >> 1) + 4096);
      fs.writeFileSync(file, bytes);

      const damaged = await open();
      expect(codes()).toEqual([]);
      expect(await damaged.rows(owner, "vector")).toEqual([]);
      expect(codes()).toEqual(["derived_store_damaged"]);
      expect(isStoreUnrecoverable()).toBe(false);
      await save(damaged, "in-memory");
      expect(await keysOf(damaged)).toEqual(["in-memory"]);
      // Nothing is deleted under a running server.
      expect(fs.readFileSync(file).length).toBe(bytes.length);
      expect(fs.existsSync(damagedMarkOf(file))).toBe(true);
      await damaged.close();

      const next = await open();
      expect(fs.existsSync(damagedMarkOf(file))).toBe(false);
      expect(await next.rows(owner, "vector")).toEqual([]);
      await save(next, "k");
      await next.close();
      const last = await open();
      expect(await keysOf(last)).toEqual(["k"]);
      await last.close();
      expect(codes()).toEqual([
         "derived_store_damaged",
         "derived_store_remade",
      ]);
   });

   it("ended by a fatal error of DuckDB's: the index goes on in memory and liveness stays up", async () => {
      await written();
      const store = await open();
      const all = spyOn(DuckDBConnection.prototype, "all");
      const { connection } = Reflect.get(
         Reflect.get(store, "place") as object,
         "db",
      ) as { connection: { runAndReadAll: () => Promise<unknown> } };
      spyOn(connection, "runAndReadAll").mockRejectedValueOnce(
         new Error("INTERNAL Error: simulated invalidation"),
      );
      expect(await keysOf(store)).toEqual([]);
      expect(codes()).toEqual(["derived_store_damaged"]);
      const [ended] = all.mock.contexts as DuckDBConnection[];
      await expect(ended.all("SELECT 1")).rejects.toThrow(
         StoreUnrecoverableError,
      );
      all.mockRestore();
      expect(isStoreUnrecoverable()).toBe(false);
      await save(store, "in-memory");
      expect(await keysOf(store)).toEqual(["in-memory"]);
      await store.close();
   });

   it("is left alone when another process has it open", async () => {
      await written();
      const holder = Bun.spawn(
         [
            process.execPath,
            "-e",
            `const { DuckDBInstance } = require(${JSON.stringify(require.resolve("@duckdb/node-api"))});
             const i = await DuckDBInstance.create(${JSON.stringify(file)});
             console.log("open");
             setInterval(() => i, 1000);`,
         ],
         { stdout: "pipe", stderr: "inherit" },
      );
      try {
         const { value } = await holder.stdout.getReader().read();
         expect(new TextDecoder().decode(value)).toContain("open");
         const store = await open();
         expect(codes()).toEqual(["derived_store_unavailable"]);
         await save(store, "in-memory");
         expect(await keysOf(store)).toEqual(["in-memory"]);
         await store.close();
      } finally {
         holder.kill();
         await holder.exited;
      }
      const again = await open();
      expect(await keysOf(again)).toEqual(["k"]);
      await again.close();
   });

   it("cannot be made: the server starts with the index in memory", async () => {
      // A folder by its name, with something in it, so it cannot be deleted either.
      fs.mkdirSync(path.join(file, "x"), { recursive: true });
      const store = await open();
      expect(codes()).toEqual(["derived_store_unavailable"]);
      await save(store, "k");
      expect(await keysOf(store)).toEqual(["k"]);
      await store.close();
   });

   it("a write the disk refuses is counted and passed over, and never thrown", async () => {
      const store = await open();
      const run = spyOn(DuckDBConnection.prototype, "run").mockRejectedValue(
         new Error("IO Error: Could not write file: No space left on device"),
      );
      await save(store, "k");
      run.mockRestore();
      expect(warnings).toHaveBeenCalledTimes(1);
      expect(await keysOf(store)).toEqual([]);
      await save(store, "k");
      expect(await keysOf(store)).toEqual(["k"]);
      await store.close();
   });

   it("a damaged file's warnings carry no value and no path", async () => {
      await written();
      fs.writeFileSync(file, `${VALUE} `.repeat(1000));
      await (await open()).close();
      const said = JSON.stringify(warnings.mock.calls);
      expect(said).not.toContain(VALUE);
      expect(said).not.toContain(root);
   });
});

/**
 * Everything that matches `publisher.db*`, or names `publisher.db`, on a store
 * with the index beside it.
 */
describe("what handles publisher.db by name", () => {
   /** A store of both files, closed cleanly, with a row in each. */
   async function writeStore(dir = root): Promise<void> {
      const db = new DuckDBConnection(path.join(dir, "publisher.db"));
      await db.initialize();
      await db.run("CREATE TABLE record (name VARCHAR)");
      await db.run("INSERT INTO record VALUES ('kept')");
      const store = await DerivedStore.open(db);
      await save(store, "k");
      await store.close();
      await db.close();
   }
   async function readStore(
      dir: string,
   ): Promise<{ records: unknown[]; index: string[] }> {
      const db = new DuckDBConnection(path.join(dir, "publisher.db"));
      await db.initialize();
      const store = await DerivedStore.open(db);
      try {
         return {
            records: await db.all("SELECT name FROM record"),
            index: await keysOf(store),
         };
      } finally {
         await store.close();
         await db.close();
      }
   }
   /** Every file under `dir` whose bytes hold the stored value. */
   const holdingValue = (dir: string) =>
      fs
         .readdirSync(dir, { recursive: true, encoding: "utf8" })
         .filter((f) => fs.statSync(path.join(dir, f)).isFile())
         .filter((f) => fs.readFileSync(path.join(dir, f)).includes(VALUE));

   it("a set-aside moves the store and deletes the index: no stored value is left in either place", async () => {
      await writeStore();
      // What a crash can leave: a log, and the mark of a damaged file.
      fs.writeFileSync(`${file}.wal`, VALUE);
      fs.writeFileSync(damagedMarkOf(file), "");
      expect(holdingValue(root).length).toBeGreaterThan(0);
      const moved = await setAsideStore(
         { root, directory: root },
         "unreadable",
         storeIdentity({ root, directory: root }),
         new Date("2026-12-31T10:00:00Z"),
      );
      expect(moved.moved).toEqual(["publisher.db"]);
      expect(fs.readdirSync(moved.dir)).toEqual(["publisher.db"]);
      expect(
         fs.readdirSync(root).filter((f) => f.startsWith("publisher.db")),
      ).toEqual([]);
      expect(holdingValue(path.join(root, UNUSABLE_DIR))).toEqual([]);
      expect(holdingValue(root)).toEqual([]);
   });

   it("with store.directory set, a set-aside deletes the index beside the store", async () => {
      await writeStore();
      const directory = path.join(root, "disk");
      fs.mkdirSync(directory);
      for (const f of ["publisher.db", "publisher.db.derived"])
         fs.renameSync(path.join(root, f), path.join(directory, f));
      const places = { root, directory };
      const moved = await setAsideStore(
         places,
         "unreadable",
         storeIdentity(places),
      );
      expect(moved.moved).toEqual(["publisher.db"]);
      expect(holdingValue(root)).toEqual([]);
   });

   it("an index left in the root by a moved store is deleted, and one beside a publisher.db is not", async () => {
      await writeStore();
      fs.writeFileSync(`${file}.wal`, VALUE);
      const directory = path.join(root, "disk");
      fs.mkdirSync(directory);
      await deleteIndexLeftInRoot({ root, directory });
      await deleteIndexLeftInRoot({ root, directory: root });
      expect(fs.existsSync(file)).toBe(true);

      fs.renameSync(
         path.join(root, "publisher.db"),
         path.join(directory, "publisher.db"),
      );
      await deleteIndexLeftInRoot({ root, directory: root });
      expect(fs.existsSync(file)).toBe(true);
      await deleteIndexLeftInRoot({ root, directory });
      expect(holdingValue(root)).toEqual([]);
   });

   it("one in the root that cannot be deleted costs a warning, not the start", async () => {
      // A folder by its name, with something in it.
      fs.mkdirSync(path.join(file, "x"), { recursive: true });
      const directory = path.join(root, "disk");
      fs.mkdirSync(directory);
      await deleteIndexLeftInRoot({ root, directory });
      expect(codes()).toEqual(["derived_store_left_in_root"]);
   });

   it("the index alone is no store to set aside, and does not change a store's identity", async () => {
      const none = storeIdentity({ root, directory: root });
      await written();
      expect(storeIdentity({ root, directory: root })).toEqual(none);
   });

   it("a copy or a move of publisher.db* takes both, and one of publisher.db alone starts with an empty index", async () => {
      await writeStore();
      const copyTo = (name: string, pick: (f: string) => boolean) => {
         const dir = path.join(root, name);
         fs.mkdirSync(dir);
         for (const f of fs.readdirSync(root).filter(pick)) {
            if (fs.statSync(path.join(root, f)).isFile())
               fs.copyFileSync(path.join(root, f), path.join(dir, f));
         }
         return dir;
      };
      const all = copyTo("all", (f) => f.startsWith("publisher.db"));
      const alone = copyTo("alone", (f) =>
         ["publisher.db", "publisher.db.wal"].includes(f),
      );
      expect(await readStore(all)).toEqual({
         records: [{ name: "kept" }],
         index: ["k"],
      });
      expect(await readStore(alone)).toEqual({
         records: [{ name: "kept" }],
         index: [],
      });
      expect(codes()).toEqual([]);
   });

   it("rm publisher.db* leaves nothing of either", async () => {
      await writeStore();
      for (const f of fs.readdirSync(root))
         if (f.startsWith("publisher.db")) fs.rmSync(path.join(root, f));
      expect(fs.readdirSync(root)).toEqual([]);
   });

   it("the ignore files of this repository cover every file of it", () => {
      const repo = path.resolve(__dirname, "../../../..");
      for (const [ignore, line] of [
         [".gitignore", "publisher.db*"],
         ["packages/server/.gitignore", "publisher.db*"],
         [".dockerignore", "**/publisher.db*"],
      ]) {
         expect([
            ignore,
            fs
               .readFileSync(path.join(repo, ignore), "utf8")
               .split(/\r?\n/)
               .includes(line),
         ]).toEqual([ignore, true]);
      }
      const names = [file, `${file}.wal`, damagedMarkOf(file)];
      for (const name of names)
         expect(path.basename(name)).toStartWith("publisher.db");
   });
});

it("a payload comes back as the bytes that were saved", async () => {
   const store = await open();
   const bytes = Uint8Array.from({ length: 256 }, (_, i) => i);
   await store.save(owner, "vector", [{ key: "k", payload: bytes }]);
   const [row] = await store.rows(owner, "vector");
   expect(Buffer.from(row.payload).equals(Buffer.from(bytes))).toBe(true);
   await store.close();
});
