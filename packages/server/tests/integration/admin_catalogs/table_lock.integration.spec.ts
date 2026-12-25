// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The admission a table load goes through (a per-table advisory lock in the
 * catalog database, and the process's load slot) against a real Postgres. Same
 * environment as the admin integration spec; skipped without it.
 */
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { createHash } from "crypto";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { Client } from "pg";
import {
   CatalogAdmin,
   CatalogAdminError,
} from "../../../src/service/admin/catalog_admin";
import { resetInstrumentsForTesting } from "../../../src/telemetry";
import { startMetricsHarness } from "../../../src/test_helpers/metrics_harness";
import { pollFor } from "../../../src/test_helpers/poll";
import { SUPERUSER, superuser } from "./superuser";

const DB = `table_lock_${process.pid}`;

async function refusal(p: Promise<unknown>): Promise<CatalogAdminError> {
   const error = await p.then(
      () => undefined,
      (e) => e,
   );
   expect(error).toBeInstanceOf(CatalogAdminError);
   return error as CatalogAdminError;
}

describe.skipIf(!SUPERUSER)("table load admission", () => {
   const root = mkdtempSync(join(tmpdir(), "table-lock-"));
   let admin: CatalogAdmin;

   beforeAll(async () => {
      await superuser(`DROP DATABASE IF EXISTS ${DB} WITH (FORCE)`);
      await superuser(`CREATE DATABASE ${DB}`);
      admin = new CatalogAdmin(
         {
            catalogDatabase: `${SUPERUSER} dbname=${DB}`,
            // A short wait, so a spec that holds the slot sees the refusal in milliseconds.
            loadSlotWaitMillis: 300,
         },
         "admin-only",
      );
   });

   afterAll(async () => {
      rmSync(root, { recursive: true, force: true });
      await superuser(`DROP DATABASE IF EXISTS ${DB} WITH (FORCE)`);
   });

   it("refuses a second lock on the same table while the first is held", async () => {
      await admin.withTableLock("c", "s", "t", async () => {
         const error = await refusal(
            admin.withTableLock("c", "s", "t", async () => "never"),
         );
         expect([error.status, error.reason]).toEqual([503, "LOAD_BUSY"]);
         // The schema and table are folded as the engine folds them.
         expect(
            (
               await refusal(
                  admin.withTableLock("c", "S", "T", async () => "never"),
               )
            ).reason,
         ).toBe("LOAD_BUSY");
         // The catalog is not: another catalog's table of the same name is free.
         expect(
            await admin.withTableLock("C", "s", "t", async () => "ran"),
         ).toBe("ran");
      });
   });

   describe("a schema DELETE (0.26.0)", () => {
      /** `admin` with its schema drop held at its attach until `release`, as a drop in the middle of its CASCADE. */
      const pausedDrop = () => {
         let release!: () => void;
         const gate = new Promise<void>((resolve) => (release = resolve));
         let entered!: () => void;
         const inside = new Promise<void>((resolve) => (entered = resolve));
         const attach = spyOn(
            admin as unknown as { withAttached: () => Promise<unknown> },
            "withAttached",
         ).mockImplementation(async () => {
            entered();
            await gate;
         });
         const drop = admin.deleteSchema("c", "s");
         return { drop, inside, release, restore: () => attach.mockRestore() };
      };

      it("is refused while a write of one of the schema's tables runs, in any case, and nothing is dropped", async () => {
         const attach = spyOn(
            admin as unknown as { withAttached: () => Promise<unknown> },
            "withAttached",
         );
         try {
            await admin.withTableLock("c", "s", "t", async () => {
               for (const schema of ["s", "S"]) {
                  const error = await refusal(admin.deleteSchema("c", schema));
                  expect([error.status, error.reason, error.detail]).toEqual([
                     503,
                     "LOAD_BUSY",
                     { cause: "lock" },
                  ]);
               }
            });
            expect(attach).not.toHaveBeenCalled();
         } finally {
            attach.mockRestore();
         }
      });

      it("refuses a write that would create a table in the schema while it drops, and lets other schemas' through", async () => {
         const paused = pausedDrop();
         try {
            await paused.inside;
            for (const schema of ["s", "S"]) {
               const error = await refusal(
                  admin.withTableLock(
                     "c",
                     schema,
                     "created_after",
                     async () => "written",
                  ),
               );
               expect([error.status, error.reason, error.detail]).toEqual([
                  503,
                  "LOAD_BUSY",
                  { cause: "lock" },
               ]);
               expect(error.message).toContain("is being deleted");
            }
            expect(
               await admin.withTableLock("c", "other", "t", async () => "ran"),
            ).toBe("ran");
         } finally {
            paused.release();
            await paused.drop;
            paused.restore();
         }
         // Once the drop is done the schema's tables are written again.
         expect(
            await admin.withTableLock(
               "c",
               "s",
               "created_after",
               async () => "written",
            ),
         ).toBe("written");
      });

      it("refuses with LOAD_BUSY (lost), and drops nothing, when its lock's connection dies before the DROP", async () => {
         let release!: () => void;
         const gate = new Promise<void>((resolve) => (release = resolve));
         let entered!: () => void;
         const inside = new Promise<void>((resolve) => (entered = resolve));
         const sent: string[] = [];
         const attach = spyOn(
            admin as unknown as {
               withAttached: (
                  n: string,
                  m: string,
                  fn: (s: unknown) => Promise<unknown>,
               ) => Promise<unknown>;
            },
            "withAttached",
         ).mockImplementation(async (_n, _m, fn) => {
            entered();
            await gate;
            return fn({
               runSQL: async (sql: string) => {
                  sent.push(sql);
                  return { rows: [] };
               },
            });
         });
         try {
            const drop = admin.deleteSchema("c", "s");
            await inside;
            const [{ pid }] = await superuser(
               `SELECT l.pid FROM pg_locks l JOIN pg_database d ON d.oid = l.database
                WHERE l.locktype = 'advisory' AND l.granted AND d.datname = '${DB}'`,
            );
            await superuser(`SELECT pg_terminate_backend(${Number(pid)})`);
            release();
            const error = await refusal(drop);
            expect([error.status, error.reason, error.detail]).toEqual([
               503,
               "LOAD_BUSY",
               { cause: "lost" },
            ]);
            expect(sent).toEqual([]);
         } finally {
            attach.mockRestore();
         }
      });

      it("lets two writes of one schema's tables run at once: the schema's lock is shared among them", async () => {
         const result = await admin.withTableLock("c", "s", "a", () =>
            admin.withTableLock("c", "s", "b", async () => "both"),
         );
         expect(result).toBe("both");
      });
   });

   it("does not block a different table", async () => {
      const result = await admin.withTableLock("c", "s", "t", () =>
         admin.withTableLock("c", "s", "other", async () => "ran"),
      );
      expect(result).toBe("ran");
   });

   it("releases the lock when the callback throws", async () => {
      await expect(
         admin.withTableLock("c", "s", "t", async () => {
            throw new Error("load failed");
         }),
      ).rejects.toThrow("load failed");
      expect(
         await admin.withTableLock("c", "s", "t", async () => "again"),
      ).toBe("again");
   });

   it("answers reads of the catalog database on the lock's own connection", async () => {
      const rows = await admin.withTableLock("c", "s", "t", ({ pg }) =>
         pg("SELECT current_database() AS db"),
      );
      expect(rows).toEqual([{ db: DB }]);
   });

   it("fails assertLockHeld once the lock's backend is gone", async () => {
      await admin.withTableLock(
         "c",
         "s",
         "t",
         async ({ pg, assertLockHeld }) => {
            await assertLockHeld();
            const [{ pid }] = await pg("SELECT pg_backend_pid() AS pid");
            await superuser(`SELECT pg_terminate_backend(${Number(pid)})`);
            const error = await refusal(assertLockHeld());
            expect([error.status, error.reason]).toEqual([503, "LOAD_BUSY"]);
         },
      );
      // The dead connection's lock went with it.
      expect(await admin.withTableLock("c", "s", "t", async () => "free")).toBe(
         "free",
      );
   });

   it("drops a connection whose query stops answering: the refusal is LOAD_BUSY and the backend's lock is freed", async () => {
      const slow = new CatalogAdmin(
         {
            catalogDatabase: `${SUPERUSER} dbname=${DB}`,
            lockQueryTimeoutMillis: 300,
         },
         "admin-only",
      );
      const advisoryLocks = async () =>
         Number(
            (
               await superuser(
                  `SELECT count(*) AS n FROM pg_locks l JOIN pg_database d ON d.oid = l.database
                   WHERE l.locktype = 'advisory' AND l.granted AND d.datname = '${DB}'`,
               )
            )[0].n,
         );
      const error = await refusal(
         slow.withTableLock("c", "s", "t", async ({ pg }) => {
            // The table's lock and its schema's, shared.
            expect(await advisoryLocks()).toBe(2);
            await pg("SELECT pg_sleep(5)");
         }),
      );
      expect([error.status, error.reason]).toEqual([503, "LOAD_BUSY"]);
      // The server sees the destroyed socket once the sleeping backend next speaks.
      await pollFor(advisoryLocks, (n) => n === 0, 15_000, 10);
   });

   it("waits for the process's load slot before it asks for the table's lock, and refuses once none frees", async () => {
      const harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      try {
         await admin.withTableLock("c", "s", "t", async () => {
            const slot = (await admin.slots.acquire())!;
            try {
               // Both are held; the slot answers first, after its wait.
               const error = await refusal(
                  admin.loadTable("c", "s", "t", {
                     mode: "merge",
                     key: ["id"],
                     objects: ["o"],
                  }),
               );
               expect([error.status, error.reason, error.detail]).toEqual([
                  503,
                  "LOAD_BUSY",
                  { cause: "slot" },
               ]);
            } finally {
               slot.release();
            }
         });
         expect(
            await harness.collectCounter("publisher_load_rejections_total", {
               cause: "slot",
            }),
         ).toBe(1);
         expect(
            await harness.collectCounter("publisher_load_rejections_total", {
               cause: "lock",
            }),
         ).toBe(0);
      } finally {
         resetInstrumentsForTesting();
         await harness.shutdown();
      }
   });

   it("holds one Postgres connection across a keyed write's arrival lock and table lock", async () => {
      const lockBackends = async () =>
         Number(
            (
               await superuser(
                  `SELECT count(DISTINCT l.pid) AS n FROM pg_locks l JOIN pg_database d ON d.oid = l.database
                   WHERE l.locktype = 'advisory' AND l.granted AND d.datname = '${DB}'`,
               )
            )[0].n,
         );
      const locks = async () =>
         Number(
            (
               await superuser(
                  `SELECT count(*) AS n FROM pg_locks l JOIN pg_database d ON d.oid = l.database
                   WHERE l.locktype = 'advisory' AND l.granted AND d.datname = '${DB}'`,
               )
            )[0].n,
         );
      await admin.withTableLock(
         "c",
         "s",
         "keyed",
         async () => {
            // The key's, the table's and its schema's (shared).
            expect(await locks()).toBe(3);
            expect(await lockBackends()).toBe(1);
         },
         { keyDigest: "k", find: async () => ({ scanned: 0 }) },
      );
      // Both went with the call.
      expect(await locks()).toBe(0);
   });

   it("lets a keyed write wait at its key for longer than the connection's query timeout, without losing the connection", async () => {
      const patient = new CatalogAdmin(
         {
            catalogDatabase: `${SUPERUSER} dbname=${DB}`,
            lockQueryTimeoutMillis: 150,
            arrivalWaitMillis: 5_000,
         },
         "admin-only",
      );
      const arrival = {
         keyDigest: createHash("sha256").update("waits").digest("hex"),
         find: async () => ({ scanned: 0 }),
      };
      let waiter: Promise<string> | undefined;
      await admin.withTableLock(
         "c",
         "s",
         "waits",
         async () => {
            waiter = patient.withTableLock(
               "c",
               "s",
               "waits",
               async () => "ran",
               arrival,
            );
            // The key is held for several times the waiter's query timeout.
            await new Promise((resolve) => setTimeout(resolve, 500));
         },
         arrival,
      );
      expect(await waiter).toBe("ran");
   });

   it("counts a refusal by the table's lock, and one by a lost lock", async () => {
      const harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      try {
         await admin.withTableLock("c", "s", "t", async () => {
            await refusal(admin.withTableLock("c", "s", "t", async () => 0));
         });
         await admin.withTableLock(
            "c",
            "s",
            "t",
            async ({ pg, assertLockHeld }) => {
               const [{ pid }] = await pg("SELECT pg_backend_pid() AS pid");
               await superuser(`SELECT pg_terminate_backend(${Number(pid)})`);
               await refusal(assertLockHeld());
            },
         );
         for (const cause of ["lock", "lost"]) {
            expect(
               await harness.collectCounter("publisher_load_rejections_total", {
                  cause,
               }),
            ).toBe(1);
         }
      } finally {
         resetInstrumentsForTesting();
         await harness.shutdown();
      }
   });

   describe("a table PUT", () => {
      const request = {
         source: { uri: join(root, "ds", "x.csv"), format: "csv" },
      };

      it("waits for the process's load slot and runs when it frees, and refuses once none frees", async () => {
         mkdirSync(join(root, "ds"), { recursive: true });
         writeFileSync(join(root, "ds", "x.csv"), "id\n1\n");
         await admin.createCatalog({
            name: "ds",
            dataPath: join(root, "ds"),
            encrypted: false,
            schemas: ["s"],
         });
         const slot = (await admin.slots.acquire())!;
         try {
            const error = await refusal(
               admin.putTable("ds", "s", "t", request, false),
            );
            expect([error.status, error.reason, error.detail]).toEqual([
               503,
               "LOAD_BUSY",
               { cause: "slot" },
            ]);
         } finally {
            slot.release();
         }
         const held = (await admin.slots.acquire())!;
         const waiting = admin.putTable("ds", "s", "t", request, false);
         setTimeout(() => held.release(), 50);
         const { created } = await waiting;
         expect(created).toBe(true);
         expect(admin.slots.active).toBe(0);
      });

      it("refuses a PUT of a table another write holds the lock of, as LOAD_BUSY lock", async () => {
         await admin.withTableLock("ds", "s", "locked", async () => {
            const error = await refusal(
               admin.putTable("ds", "s", "locked", request, false),
            );
            expect([error.status, error.reason, error.detail]).toEqual([
               503,
               "LOAD_BUSY",
               { cause: "lock" },
            ]);
            expect(error.message).not.toContain("A load of");
         });
      });

      it("releases a keyed write's table lock before its slot, so a writer of the same table queued on the slot runs and meets no lock", async () => {
         const pool = new CatalogAdmin(
            {
               catalogDatabase: `${SUPERUSER} dbname=${DB}`,
               loadSlotWaitMillis: 30_000,
            },
            "admin-only",
         );
         // The first writer keeps the slot until the second is queued behind it.
         const acquire = pool.slots.acquire.bind(pool.slots);
         let calls = 0;
         let queued: () => void = () => undefined;
         const secondQueued = new Promise<void>(
            (resolve) => (queued = resolve),
         );
         const slotSpy = spyOn(pool.slots, "acquire").mockImplementation(
            async () => {
               const call = ++calls;
               if (call === 2) queued();
               const handle = await acquire();
               if (call === 1) await secondQueued;
               return handle;
            },
         );
         // A slow unlock round trip is what let the next writer reach its try-lock first.
         const query = Client.prototype.query as unknown as (
            ...args: unknown[]
         ) => Promise<unknown>;
         const querySpy = spyOn(Client.prototype, "query").mockImplementation(
            function (this: Client, ...args: unknown[]) {
               const first = args[0];
               const text =
                  typeof first === "string"
                     ? first
                     : ((first as { text?: string })?.text ?? "");
               if (!text.includes("pg_advisory_unlock_all")) {
                  return query.apply(this, args);
               }
               return new Promise((resolve) => setTimeout(resolve, 150)).then(
                  () => query.apply(this, args),
               );
            } as never,
         );
         try {
            const answers = await Promise.all([
               pool.putTable("ds", "s", "race", request, false, "race-a"),
               pool.putTable("ds", "s", "race", request, false, "race-b"),
            ]);
            expect(answers.map((a) => a.created).sort()).toEqual([false, true]);
            expect(calls).toBe(2);
         } finally {
            querySpy.mockRestore();
            slotSpy.mockRestore();
         }
      });

      it("replays a keyed PUT with its first status, before If-None-Match is checked", async () => {
         const first = await admin.putTable(
            "ds",
            "s",
            "keyed",
            request,
            true,
            "put-1",
         );
         expect(first.created).toBe(true);
         // A create-only resend of a committed create is the same 201, not a 412.
         expect(
            (await admin.putTable("ds", "s", "keyed", request, true, "put-1"))
               .created,
         ).toBe(true);
         // The same key with another body is refused.
         const reused = await refusal(
            admin.putTable(
               "ds",
               "s",
               "keyed",
               { source: { ...request.source, options: { header: false } } },
               true,
               "put-1",
            ),
         );
         expect([reused.status, reused.reason]).toEqual([
            409,
            "IDEMPOTENCY_KEY_REUSED",
         ]);
         // A replace answers 200, and its resend answers 200 again.
         const replaced = await admin.putTable(
            "ds",
            "s",
            "keyed",
            request,
            false,
            "put-2",
         );
         expect(replaced.created).toBe(false);
         expect(
            (await admin.putTable("ds", "s", "keyed", request, false, "put-2"))
               .created,
         ).toBe(false);
         // The key put-1 ended with the table it created.
         const again = await refusal(
            admin.putTable("ds", "s", "keyed", request, true, "put-1"),
         );
         expect([again.status, again.reason]).toEqual([412, "TABLE_EXISTS"]);
      });

      it("records the key's digest in the copy's snapshot, and never the key", async () => {
         await admin.putTable("ds", "s", "recorded", request, true, "put-rec");
         const [row] = await superuser(
            `SELECT commit_extra_info AS info FROM ds.ducklake_snapshot_changes WHERE commit_extra_info LIKE '{"publisherTable":1,"kind":"copy"%' ORDER BY snapshot_id DESC LIMIT 1`,
            DB,
         );
         const record = JSON.parse(String(row.info));
         expect(record).toEqual({
            publisherTable: 1,
            kind: "copy",
            keyDigest: createHash("sha256").update("put-rec").digest("hex"),
            requestDigest: expect.stringMatching(/^[0-9a-f]{64}$/),
            created: true,
         });
         expect(String(row.info)).not.toContain("put-rec");
      });

      it("replays a keyed PUT with no slot, and answers a key that is still running with 409 LOAD_IN_PROGRESS", async () => {
         await admin.putTable("ds", "s", "slotless", request, true, "put-3");
         const held = (await admin.slots.acquire())!;
         try {
            expect(
               (
                  await admin.putTable(
                     "ds",
                     "s",
                     "slotless",
                     request,
                     true,
                     "put-3",
                  )
               ).created,
            ).toBe(true);
         } finally {
            held.release();
         }
         const impatient = new CatalogAdmin(
            {
               catalogDatabase: `${SUPERUSER} dbname=${DB}`,
               arrivalWaitMillis: 300,
            },
            "admin-only",
         );
         await admin.withTableLock(
            "ds",
            "s",
            "running",
            async () => {
               const error = await refusal(
                  impatient.putTable(
                     "ds",
                     "s",
                     "running",
                     request,
                     true,
                     "put-4",
                  ),
               );
               expect([error.status, error.reason, error.headers]).toEqual([
                  409,
                  "LOAD_IN_PROGRESS",
                  { "Retry-After": "10" },
               ]);
            },
            {
               keyDigest: createHash("sha256").update("put-4").digest("hex"),
               find: async () => ({ scanned: 0 }),
            },
         );
      });
   });
});
