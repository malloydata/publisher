// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a package serves is read as one run (`newestServingRun`), not folded
// from its history. Both must give one answer for every history: the reference
// here is the same store without that read, which folds as before. On DuckDB,
// or on Postgres with PUBLISHER_TEST_CATALOG (test_helpers/spec_catalog.ts).
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import type { CatalogDriver } from "./catalog_driver";
import type { ResourceRepository } from "./DatabaseInterface";
import { createDuckDBRepository } from "./duckdb/DuckDBRepository";
import { openSpecCatalog } from "../test_helpers/spec_catalog";
import {
   type ServingReader,
   SUPERSEDED_TABLES_KEY,
} from "../service/materialization/domain/serving_line";
import { runStoreBindingResolverFor } from "../service/materialization/run/run_history";

const ENV = "env-1";
const HISTORIES = 400;
const READERS: ServingReader[] = [
   {},
   ...["1.0.0", "2.0.0", "3.0.0"].flatMap((versionId) => [
      { versionId },
      { versionId, owned: versionId },
   ]),
];

let db: CatalogDriver;
let close: () => Promise<void>;
let repo: ResourceRepository;
let folded: ResourceRepository;

beforeAll(async () => {
   ({ db, close } = await openSpecCatalog());
   repo = createDuckDBRepository(db);
   folded = {
      ...repo,
      newestServingRun: undefined,
      listRunHistory: undefined,
   };
   await repo.createEnvironment({ id: ENV, name: "env", path: "/env" });
});
afterAll(() => close());

/** Mulberry32: the same histories in every run. */
function random(seed: number): () => number {
   let a = seed;
   return () => {
      a = (a + 0x6d2b79f5) | 0;
      let t = Math.imul(a ^ (a >>> 15), 1 | a);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
   };
}

const T0 = Date.parse("2026-12-01T00:00:00.000Z");
const at = (minutes: number) => new Date(T0 + minutes * 60_000).toISOString();

/** What the generated histories held, so that none of the cases goes missing. */
const seen: Record<string, number> = {};
const saw = (what: string) => {
   seen[what] = (seen[what] ?? 0) + 1;
};

function entriesOf(next: () => number): Record<string, unknown> {
   const entries: Record<string, unknown> = {};
   for (let i = 0; i < Math.floor(next() * 4); i++) {
      const table = `t_${Math.floor(next() * 5)}`;
      const kind = Math.floor(next() * 6);
      entries[`eid-${table}`] = {
         sourceEntityId: `eid-${table}`,
         physicalTableName:
            next() < 0.2 ? `main.${table.toUpperCase()}` : table,
         rowCount: Math.floor(next() * 1000),
         ...(kind === 1 && {
            ledger: { coveredThrough: at(Math.floor(next() * 99)) },
            generation: 1 + Math.floor(next() * 9),
         }),
         ...(kind === 2 && {
            storageDestinationName: "lake",
            extract: { snapshot: Math.floor(next() * 9) },
         }),
         // An entry of a FAILED source, as releases before 0.25.0 wrote it.
         ...(kind === 3 && { error: "it failed" }),
         ...(kind === 4 && {
            contract: {
               v: 1,
               dialect: "duckdb",
               columns: [],
               keys: {
                  id: { unique: true },
                  other: { unique: false },
                  third: { unique: true, unverified: true },
               },
            },
         }),
         // One that an instruction carried from elsewhere: thin.
         ...(kind === 5 && { connectionName: "warehouse", imported: true }),
      };
      saw(
         [
            "plain",
            "incremental",
            "extract",
            "legacy failed",
            "keys",
            "imported",
         ][kind],
      );
   }
   return entries;
}

function manifestOf(next: () => number): string | null {
   const pick = next();
   if (pick < 0.08) {
      saw("no manifest");
      return null;
   }
   if (pick < 0.12) {
      saw("a manifest with no entries field");
      return JSON.stringify({ strict: false });
   }
   if (pick < 0.14) {
      saw("a manifest that is JSON null");
      return "null";
   }
   const entries = entriesOf(next);
   if (Object.keys(entries).length === 0) saw("no entries");
   const isPartial = next() < 0.2;
   if (isPartial) saw("partial");
   return JSON.stringify({
      strict: false,
      builtAt: at(0),
      entries,
      ...(isPartial && { failures: [{ sourceName: "x", error: "no" }] }),
   });
}

/** Write one generated history as the runs of `packageName`. */
async function history(packageName: string, next: () => number) {
   const runs = Math.floor(next() * 12);
   for (let i = 0; i < runs; i++) {
      const pick = next();
      const status =
         pick < 0.7
            ? "MANIFEST_FILE_READY"
            : pick < 0.78
              ? "FAILED"
              : pick < 0.84
                ? "CANCELLED"
                : pick < 0.91
                  ? "PENDING"
                  : pick < 0.98
                    ? "MANIFEST_ROWS_READY"
                    : "STATUS_OF_A_LATER_RELEASE";
      saw(status);
      // One minute each, so that no two were created at once; what they
      // completed at is in any order, and often the same.
      const completed =
         next() < 0.12 ? null : at(i + Math.floor(next() * 6) - 1);
      if (completed === null) saw("no completed_at");
      const superseded =
         next() < 0.25 ? [`t_${Math.floor(next() * 5)}`, 7] : undefined;
      if (superseded) saw("superseded");
      const choose = <T>(...of: T[]) => of[Math.floor(next() * of.length)];
      await db.run(
         `INSERT INTO materializations (id, environment_id, package_name, status, active_key, metadata, manifest, completed_at, created_at, updated_at, version, mode, scope)
          VALUES (?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?)`,
         [
            `${packageName}-${Math.floor(next() * 1e9)}-${i}`,
            ENV,
            packageName,
            status,
            next() < 0.1
               ? null
               : JSON.stringify({
                    // What the columns say, not this, decides.
                    mode: "auto",
                    ...(superseded && { [SUPERSEDED_TABLES_KEY]: superseded }),
                 }),
            manifestOf(next),
            completed,
            at(i),
            at(i),
            choose(null, "1.0.0", "2.0.0", "2.0.0", "3.0.0"),
            choose(null, "auto", "auto", "orchestrated"),
            choose(null, "package", "version", "version"),
         ],
      );
   }
}

const ask = (from: ResourceRepository, name: string, reader: ServingReader) =>
   runStoreBindingResolverFor(from, ENV)(name, reader);

describe("what a package serves, read as one run", () => {
   it("is what folding its whole history gives, for every reader", async () => {
      let served = 0;
      let read = 0;
      const reads = spyOn(repo, "listRunHistory");
      for (let seed = 1; seed <= HISTORIES; seed++) {
         const name = `pkg-${seed}`;
         await history(name, random(seed));
         for (const reader of READERS) {
            repo.forgetRunHistory!();
            const answer = await ask(repo, name, reader);
            const reference = await ask(folded, name, reader);
            const what = { seed, reader };
            expect({ ...what, answer }).toEqual({
               ...what,
               answer: reference,
            });
            // The order of the entries too.
            expect(Object.keys(answer)).toEqual(Object.keys(reference));
            read++;
            if (Object.keys(answer).length > 0) served++;
         }
      }
      // Most answers bind something, and few of them needed the history.
      expect(served).toBeGreaterThan(read / 4);
      expect(reads.mock.calls.length).toBeLessThan(read / 10);
      reads.mockRestore();
      for (const what of [
         "MANIFEST_FILE_READY",
         "FAILED",
         "CANCELLED",
         "PENDING",
         "MANIFEST_ROWS_READY",
         "STATUS_OF_A_LATER_RELEASE",
         "superseded",
         "incremental",
         "extract",
         "legacy failed",
         "keys",
         "imported",
         "partial",
         "no entries",
         "no manifest",
         "a manifest with no entries field",
         "a manifest that is JSON null",
         "no completed_at",
      ]) {
         expect([what, seen[what] ?? 0]).toEqual([what, expect.any(Number)]);
         expect(seen[what] ?? 0).toBeGreaterThan(10);
      }
   }, 300_000);

   it("follows a run through the store's own writes", async () => {
      const same = async (what: string) => {
         for (const reader of READERS) {
            repo.forgetRunHistory!();
            expect({ what, answer: await ask(repo, "pkg", reader) }).toEqual({
               what,
               answer: await ask(folded, "pkg", reader),
            });
         }
      };
      await same("no run");
      const manifest = (table: string) =>
         ({
            strict: false,
            entries: {
               [table]: {
                  sourceEntityId: table,
                  physicalTableName: table,
                  contract: {
                     v: 1,
                     columns: [],
                     keys: { id: { unique: true } },
                  },
               },
            },
         }) as never;
      const make = async (version: string, mode: string, scope?: string) => {
         const run = await repo.createMaterialization(
            ENV,
            "pkg",
            "PENDING",
            { mode, ...(scope && { scope }) },
            { version, ...(scope === "version" && { lockVersion: version }) },
         );
         await same(`${version} pending`);
         return run;
      };
      const first = await make("1.0.0", "auto", "package");
      await repo.updateMaterialization(first.id, {
         status: "MANIFEST_FILE_READY",
         manifest: manifest("t_a"),
         completedAt: new Date(),
      });
      await same("committed");
      expect(await ask(repo, "pkg", { versionId: "1.0.0" })).toMatchObject({
         t_a: { contract: { keys: { id: { unique: true } } } },
      });
      const owned = await make("2.0.0", "auto", "version");
      // One that is active takes the passed checks out of what is bound.
      const { t_a } = await ask(repo, "pkg", { versionId: "1.0.0" });
      expect(t_a.contract).not.toHaveProperty("keys");
      await repo.updateMaterialization(owned.id, {
         status: "MANIFEST_FILE_READY",
         manifest: manifest("t_b"),
         completedAt: new Date(),
      });
      await same("a version's own run committed");
      await repo.updateMaterialization(first.id, {
         metadata: { mode: "auto", [SUPERSEDED_TABLES_KEY]: ["t_a"] },
      });
      await same("superseded");
      await repo.deleteMaterialization(first.id);
      await same("deleted");
   });

   it.each([
      // When each run was created and completed. Finer than a millisecond is
      // finer than Publisher writes them.
      [
         "created under a millisecond apart",
         { old: [".000100", ".000500"], new: [".000200", ".000500"] },
         "new",
      ],
      [
         "completed under a millisecond apart, in two of them",
         { old: [".000100", ".001100"], new: [".000200", ".000900"] },
         "old",
      ],
      [
         "created and completed at the same times",
         { old: [".000100", ".000500"], new: [".000100", ".000500"] },
         expect.any(String),
      ],
   ])("orders two runs %s as the fold does", async (what, runs, wins) => {
      const minute = "2026-12-01T00:00:00";
      const name = `times ${what}`;
      for (const [table, [created, completed]] of Object.entries(runs)) {
         await db.run(
            `INSERT INTO materializations (id, environment_id, package_name, status, manifest, completed_at, created_at, updated_at)
                VALUES (?, ?, ?, 'MANIFEST_FILE_READY', ?, ?, ?, ?)`,
            [
               `${name}-${table}`,
               ENV,
               name,
               JSON.stringify({
                  entries: {
                     [table]: {
                        sourceEntityId: table,
                        physicalTableName: table,
                     },
                  },
               }),
               `${minute}${completed}Z`,
               `${minute}${created}Z`,
               `${minute}${created}Z`,
            ],
         );
      }
      repo.forgetRunHistory!();
      const answer = await ask(repo, name, {});
      expect(answer).toEqual(await ask(folded, name, {}));
      expect(Object.keys(answer)).toEqual([wins]);
   });

   it("is the history that is in memory, when it is, and no read of the store", async () => {
      await history("kept", random(7));
      for (const reader of READERS) {
         const reference = await ask(folded, "kept", reader);
         await repo.listRunHistory!(ENV, "kept");
         const reads = [spyOn(db, "get"), spyOn(db, "all")];
         expect(await ask(repo, "kept", reader)).toEqual(reference);
         for (const read of reads) {
            expect(read).not.toHaveBeenCalled();
            read.mockRestore();
         }
      }
   });
});
