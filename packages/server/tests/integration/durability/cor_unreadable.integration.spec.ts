// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Behaviour matrix row cor-unreadable: a publisher.db that cannot be opened.
 *
 * A store is built (one configured package, one published over the API) and
 * stopped. Each case damages a copy of it, restarts without
 * `--initialize-storage`, and checks the boot refuses with DuckDB's own
 * reason instead of rebuilding over the file: PUBLISHER_INIT_FAILED with the
 * reason and the ways to recover, the reason in /status `initError`,
 * readiness 503, liveness 200, the process still up, and publisher.db and its
 * WAL byte-identical afterwards.
 *
 * With `store.onUnusable: recreate` the same damage is set aside whole under
 * `.unusable/` and the boot reaches ready on an empty store, loaded from the
 * config as a first boot is.
 *
 * A missing or torn (truncated) WAL is not a case here, because it is not
 * refused: the boot applies the migrations again and reaches ready on an
 * empty store (a torn WAL replays only the entries before the tear), losing
 * every commit that was only in the WAL, which is every commit, since nothing
 * checkpoints the store, not even a clean stop. That is #2345, and
 * cor_wal_loss.integration.spec.ts asserts its fix.
 *
 * The store holds absolute environment paths, so every case runs at the one
 * root path, restored from a pristine copy before each.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import path from "path";
import { tempDir } from "../../harness/spawn_server";
import {
   boot,
   checkpoint,
   get,
   post,
   query,
   settle,
   sha,
   snapshot,
   writeFiles,
} from "./helpers";

const ENV = "env1";

const pkgFiles = (name: string, n: number) => ({
   "publisher.json": JSON.stringify({ name, version: "1.0.0" }),
   "model.malloy": `source: base is duckdb.sql("SELECT ${n} as n")\n`,
});

/** The entries from `at` when they chain to the end of `data`, else undefined. */
function chainFrom(
   data: Buffer,
   at: number,
): { start: number; payload: number; size: number }[] | undefined {
   const entries: { start: number; payload: number; size: number }[] = [];
   while (at < data.length) {
      if (at + 16 > data.length) return undefined;
      const size = Number(data.readBigUInt64LE(at));
      if (size === 0 || at + 16 + size > data.length) return undefined;
      entries.push({ start: at, payload: at + 16, size });
      at += 16 + size;
   }
   return entries;
}

/**
 * The entries of a DuckDB WAL: after its header, each is a `uint64` payload
 * size, a `uint64` checksum of the payload, then the payload. The header is a
 * serialized object ending in the `0xFFFF` end marker: 8 bytes on DuckDB 1.5,
 * longer on 2.0, which adds the database's identifier. It ends at the first
 * marker after which the entries chain to the end of the file. Throws when no
 * marker does, so a change to DuckDB's format fails here rather than damaging
 * something else.
 */
function walEntries(
   file: string,
): { start: number; payload: number; size: number }[] {
   const data = fs.readFileSync(file);
   for (let end = 2; end <= Math.min(data.length, 256); end++) {
      if (data[end - 2] !== 0xff || data[end - 1] !== 0xff) continue;
      const entries = chainFrom(data, end);
      if (entries && entries.length > 0) return entries;
   }
   throw new Error(`${file}: does not read as a WAL header and entry chain`);
}

/** The WAL entry nearest the middle of the file whose payload holds 32 bytes or more. */
function middleEntry(file: string): {
   start: number;
   payload: number;
   size: number;
} {
   const middle = fs.statSync(file).size / 2;
   const candidates = walEntries(file).filter((e) => e.size >= 32);
   if (candidates.length === 0) throw new Error(`${file}: no entry to damage`);
   return candidates.reduce((best, e) =>
      Math.abs(e.start - middle) < Math.abs(best.start - middle) ? e : best,
   );
}

/** XOR `length` bytes of `file` at `offset`, so the bytes certainly change. */
function flip(file: string, offset: number, length = 32): void {
   const fd = fs.openSync(file, "r+");
   try {
      const buf = Buffer.alloc(length);
      const read = fs.readSync(fd, buf, 0, length, offset);
      if (read < length) throw new Error(`${file} is shorter than ${offset}`);
      for (let i = 0; i < length; i++) buf[i] ^= 0xff;
      fs.writeSync(fd, buf, 0, length, offset);
   } finally {
      fs.closeSync(fd);
   }
}

interface Damage {
   name: string;
   /** What DuckDB says, as far as it is stable across versions. */
   reason: RegExp;
   /** Runs on the root before it is damaged. */
   prepare?: (db: string) => Promise<void>;
   apply: (db: string) => void;
}

const wal = (db: string) => `${db}.wal`;

const DAMAGES: Damage[] = [
   {
      name: "truncated to half",
      reason: /IO Error: .*(Could not read enough bytes|not a valid DuckDB)/s,
      apply: (db) => fs.truncateSync(db, Math.floor(fs.statSync(db).size / 2)),
   },
   {
      name: "truncated to 0 bytes",
      reason: /IO Error: .*not a valid DuckDB database file/s,
      apply: (db) => fs.truncateSync(db, 0),
   },
   {
      name: "header bytes flipped",
      reason: /IO Error: .*not a valid DuckDB database file/s,
      apply: (db) => flip(db, 8),
   },
   {
      name: "a checksummed data block flipped after CHECKPOINT",
      reason:
         /(IO|Data Corruption) Error: Corrupt database file: computed checksum/,
      prepare: checkpoint,
      // A 4 KiB main header and two 4 KiB database headers, then the first block.
      apply: (db) => flip(db, 12 * 1024 + 64),
   },
   {
      name: "the WAL flipped mid-entry",
      reason: /Failure while replaying WAL file .*Corrupt WAL file/s,
      // Inside an entry's payload, which its checksum covers. Not at a fixed
      // offset: one that lands on an entry's size field reads as a WAL torn
      // there, which DuckDB replays up to and serves (the torn-WAL case
      // above, not this one), and where the middle of the file falls moves
      // with every byte the store writes, its paths included.
      apply: (db) => {
         const entry = middleEntry(wal(db));
         flip(wal(db), entry.payload, 32);
      },
   },
];

// The reasons asserted are DuckDB's POSIX messages, not verified on Windows.
describe.skipIf(process.platform === "win32")(
   "cor-unreadable: a publisher.db that cannot be opened",
   () => {
      const scratch = tempDir("durability-unreadable-");
      const root = path.join(scratch.dir, "root");
      const pristine = path.join(scratch.dir, "pristine");

      beforeAll(async () => {
         fs.mkdirSync(root);
         const configured = writeFiles(
            path.join(scratch.dir, "cfgpkg"),
            pkgFiles("cfgpkg", 1),
         );
         const published = writeFiles(
            path.join(scratch.dir, "apipkg"),
            pkgFiles("apipkg", 10),
         );
         fs.writeFileSync(
            path.join(root, "publisher.config.json"),
            JSON.stringify({
               frozenConfig: false,
               environments: [
                  {
                     name: ENV,
                     packages: [{ name: "cfgpkg", location: configured }],
                     connections: [],
                  },
               ],
            }),
         );
         const server = await boot(root, { init: true });
         try {
            expect((await settle(server)).state).toBe("ready");
            const res = await post(
               server,
               `/api/v0/environments/${ENV}/packages`,
               { name: "apipkg", location: published },
            );
            expect(res.status).toBe(200);
            // Control: the store serves both packages before it is damaged.
            for (const name of ["cfgpkg", "apipkg"]) {
               expect(
                  (
                     await query(
                        server,
                        ENV,
                        name,
                        "model.malloy",
                        "run: base -> { select: n }",
                     )
                  ).status,
               ).toBe(200);
            }
         } finally {
            await server.stop();
         }
         // The harness stops with SIGKILL, so the store keeps the WAL of its last
         // commits: the case that damages the WAL needs one to land on.
         fs.cpSync(root, pristine, { recursive: true });
      }, 200_000);

      afterAll(() => scratch.cleanup());

      for (const damage of DAMAGES) {
         it(`refuses, names DuckDB's reason, and leaves the files alone: ${damage.name}`, async () => {
            fs.rmSync(root, { recursive: true, force: true });
            fs.cpSync(pristine, root, { recursive: true });
            const db = path.join(root, "publisher.db");
            await damage.prepare?.(db);
            const target = damage.name.includes("WAL") ? wal(db) : db;
            // The damage must have something to land on.
            expect(fs.existsSync(target)).toBe(true);
            expect(fs.statSync(target).size).toBeGreaterThan(64);
            const before = sha(target);
            damage.apply(db);
            // Reachability: the file really is damaged now.
            expect(sha(target)).not.toBe(before);
            const damaged = snapshot(root);

            const server = await boot(root);
            try {
               const outcome = await settle(server);
               expect(outcome.state).toBe("init-failed");
               const line = (outcome as { line: string }).line;
               expect(line).toMatch(damage.reason);
               expect(line).toContain("DuckDB cannot read it");
               expect(line).toContain(
                  "To recover: restore the whole backup set",
               );

               const status = await get(server, "/api/v0/status");
               expect(status.status).toBe(200);
               expect(status.body.initError).toMatch(damage.reason);
               expect(status.body.operationalState).not.toBe("serving");
               expect((await get(server, "/health/readiness")).status).toBe(
                  503,
               );
               expect((await get(server, "/health/liveness")).status).toBe(200);
               expect(server.exited()).toBe(false);
            } finally {
               await server.stop();
            }
            // Not repaired, not reset, not replaced.
            expect(snapshot(root)).toEqual(damaged);
         }, 200_000);
      }

      for (const damage of DAMAGES) {
         it(`with store.onUnusable=recreate, says why, sets it aside and boots on an empty store: ${damage.name}`, async () => {
            fs.rmSync(root, { recursive: true, force: true });
            fs.cpSync(pristine, root, { recursive: true });
            const db = path.join(root, "publisher.db");
            await damage.prepare?.(db);
            damage.apply(db);
            const damagedDb = sha(db);
            // The case that damages the log is only proven kept if the log is.
            const damagedWal = fs.existsSync(wal(db))
               ? sha(wal(db))
               : undefined;

            const server = await boot(root, {
               env: { PUBLISHER_STORE_ON_UNUSABLE: "recreate" },
            });
            try {
               expect((await settle(server)).state).toBe("ready");
               const status = await get(server, "/api/v0/status");
               expect(status.body.initError ?? null).toBeNull();
               expect(server.output()).toContain("store_recreated");
               expect(server.output()).toContain("DuckDB cannot read it");
               expect(server.output()).toContain("Recreating it: set aside in");
               // An empty store boots from the config: the configured package
               // serves again, the one published over the API is gone.
               expect(
                  (
                     await query(
                        server,
                        ENV,
                        "cfgpkg",
                        "model.malloy",
                        "run: base -> { select: n }",
                     )
                  ).body,
               ).toEqual([{ n: 1 }]);
               const listing = await get(
                  server,
                  `/api/v0/environments/${ENV}/packages`,
               );
               expect(
                  listing.body.map((p: { name: string }) => p.name),
               ).toEqual(["cfgpkg"]);
            } finally {
               await server.stop();
            }
            // The damaged store is kept, whole, for an operator to look at.
            const [moved] = fs.readdirSync(path.join(root, ".unusable"));
            expect(
               sha(path.join(root, ".unusable", moved, "publisher.db")),
            ).toBe(damagedDb);
            if (damagedWal !== undefined) {
               expect(
                  sha(path.join(root, ".unusable", moved, "publisher.db.wal")),
               ).toBe(damagedWal);
            }
            // The package published over the API went with it, files and all,
            // set aside inside publisher_data: on its own disk.
            expect(
               fs.existsSync(
                  path.join(
                     root,
                     "publisher_data",
                     ".unusable",
                     moved,
                     ENV,
                     "apipkg",
                  ),
               ),
            ).toBe(true);
         }, 200_000);
      }
   },
);
