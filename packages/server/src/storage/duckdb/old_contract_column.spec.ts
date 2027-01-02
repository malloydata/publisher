// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `version_contracts.contract`, which no reader uses from 0.33.0: what an open
// moves out of it, what 0.32.0 finds after a rollback, and a store without it.

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { contractFileOf } from "../../service/address/contract_file";
import { contractRowGuard } from "../../service/address/contract_row_guard";
import { putContractLocation } from "../../test_helpers/contract_location";
import { emptyOldContracts } from "../../test_helpers/empty_old_contracts";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import {
   keepWhole0320,
   putCaptured0320,
   putRequests0320,
   read0320,
} from "../../test_helpers/version_contracts_0320";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type {
   PublishedContract,
   ResourceRepository,
   VersionContractStore,
} from "../DatabaseInterface";
import { createDuckDBRepository } from "./DuckDBRepository";
import { initializeSchema } from "./schema";
import { moveOldContracts } from "./VersionContractRepository";

type Key = readonly [string, string, string];
const keyOf = (version: string): Key => ["env-1", "sales", version];
const KEY = keyOf("1.0.0");
const WHERE = "environment_id = ? AND package_name = ? AND version_id = ?";
const OLD = '{ "b": 2 }';
const HOSTS = '{ "schema" : {"h":1} }\n';
const AT = "2026-12-25T10:00:00.000Z";

let db: CatalogDriver;
let close: () => Promise<void>;
let repo: ResourceRepository & Required<VersionContractStore>;

beforeEach(async () => {
   ({ db, close } = await openSpecCatalog());
   repo = createDuckDBRepository(db) as typeof repo;
   await db.run(
      `INSERT INTO environments (id, name, path, created_at, updated_at)
       VALUES ('env-1', 'env', '/env', CAST(? AS TIMESTAMP), CAST(? AS TIMESTAMP))`,
      [AT, AT],
   );
   await repo.createPackage({ environmentId: "env-1", name: "sales" });
});
afterEach(() => close());

const publish = (versionId = "1.0.0", options: PublishedContract = {}) =>
   repo.commitPublish(
      {
         versionId,
         environmentId: "env-1",
         packageName: "sales",
         dirName: versionId,
         contentHash: "content-1",
         sourceLocation: "/src",
         manifestPath: null,
         description: "",
      },
      () => true,
      options,
   );

/** A row as a release before 0.33.0 leaves it; guarded as of its own columns unless `guard` is false. */
async function rowBefore(
   key: Key,
   columns: {
      contract?: string;
      contract_location?: string;
      contract_file?: string;
      contract_hash?: string;
      contract_named?: boolean;
      inputs_hash?: string;
      capture_requests?: string;
      captured_at?: string;
   },
   guard = true,
): Promise<void> {
   const written_for = guard
      ? contractRowGuard({
           contentHash: "content-1",
           contract: columns.contract ?? null,
           contractLocation: columns.contract_location ?? null,
        })
      : null;
   const values = { ...columns, written_for };
   await db.run(
      `INSERT INTO version_contracts (environment_id, package_name, version_id, content_hash, updated_at, ${Object.keys(values).join(", ")})
       VALUES (?, ?, ?, 'content-1', CAST(? AS TIMESTAMP), ${Object.keys(values)
          .map((column) =>
             column === "captured_at" ? "CAST(? AS TIMESTAMP)" : "?",
          )
          .join(", ")})`,
      [...key, AT, ...Object.values(values)],
   );
}

const oldColumn = async (key = KEY) =>
   (await db.get<{ contract: string | null }>(
      `SELECT contract FROM version_contracts WHERE ${WHERE}`,
      [...key],
   ))!.contract;

const captured = contractFileOf('{"a":1}');
const wholeOf = (contract: string | undefined, named = false) => ({
   ...(contract !== undefined && { contract }),
   contract_file: named ? HOSTS : captured.file,
   contract_hash: named ? "hosts-hash" : captured.hash,
   contract_named: named,
   inputs_hash: "inputs-1",
   ...(named && { contract_location: "/roots/c.json" }),
});

describe("an open moves the old column", () => {
   for (const [what, columns, guard] of [
      ["a text of 0.30.x", { contract: OLD }, false],
      [
         "a text, and what a capture asked for",
         { contract: OLD, capture_requests: "[1]" },
         true,
      ],
      [
         "a text beside a location",
         { contract: OLD, contract_location: "/roots/c.json" },
         false,
      ],
      [
         "a text that 0.30.x wrote over a whole contract",
         { ...wholeOf(OLD), capture_requests: "[1]" },
         false,
      ],
   ] as const) {
      it(`${what}: it is read from the new one, and 0.32.0 reads what it read before`, async () => {
         await publish();
         await rowBefore(KEY, columns, guard);
         const before = await read0320(db, KEY);
         expect(before.old!.contract).toBe(OLD);
         await initializeSchema(db);
         expect(await read0320(db, KEY)).toEqual(before);
         expect(await repo.getVersionContract(...KEY)).toEqual(before.old);
         expect(await repo.getWholeVersionContract(...KEY)).toBeNull();
         expect(await repo.getCaptureRequests(...KEY)).toBe(before.requests);
         expect(
            await db.get(
               `SELECT contract_file, contract_hash FROM version_contracts WHERE ${WHERE}`,
               [...KEY],
            ),
         ).toEqual({
            contract_file: contractFileOf(OLD).file,
            contract_hash: contractFileOf(OLD).hash,
         });
      });
   }

   for (const [what, columns] of [
      ["its own text", wholeOf('{"a":1}')],
      ["an earlier text", wholeOf(OLD)],
      ["a text, named by a host", wholeOf(OLD, true)],
   ] as const) {
      it(`a whole contract with ${what}: the text goes, and 0.32.0 reads the same whole contract`, async () => {
         await publish();
         await rowBefore(KEY, columns);
         const { whole } = await read0320(db, KEY);
         expect(whole).not.toBeNull();
         await initializeSchema(db);
         expect(await oldColumn()).toBeNull();
         expect((await read0320(db, KEY)).whole).toEqual(whole);
         expect(await repo.getWholeVersionContract(...KEY)).toEqual(whole);
      });
   }

   for (const zone of ["UTC", "America/St_Johns"]) {
      it(`a whole contract keeps the time of its capture, on a server in ${zone}`, async () => {
         const before = process.env.TZ;
         process.env.TZ = zone;
         try {
            await publish();
            await rowBefore(KEY, { ...wholeOf('{"a":1}'), captured_at: AT });
            await initializeSchema(db);
            expect(await oldColumn()).toBeNull();
            expect(
               (await repo.getWholeVersionContract(...KEY))?.capturedAt,
            ).toEqual(new Date(AT));
            expect((await read0320(db, KEY)).whole?.capturedAt).toEqual(
               new Date(AT),
            );
         } finally {
            if (before === undefined) delete process.env.TZ;
            else process.env.TZ = before;
         }
      });
   }

   it("a host's file that is not whole, beside an earlier text: both stay, and the text is not read", async () => {
      await publish();
      const { inputs_hash: _, ...partial } = wholeOf(OLD, true);
      await rowBefore(KEY, partial);
      const before = await db.all("SELECT * FROM version_contracts");
      await initializeSchema(db);
      expect(await db.all("SELECT * FROM version_contracts")).toEqual(before);
      expect(await repo.getVersionContract(...KEY)).toEqual({
         contentHash: "content-1",
         contract: null,
         contractLocation: "/roots/c.json",
      });
   });

   it("writes nothing the second time", async () => {
      await publish();
      await publish("2.0.0");
      await rowBefore(KEY, { contract: OLD });
      await rowBefore(keyOf("2.0.0"), wholeOf(OLD));
      await moveOldContracts(db);
      const rows = await db.all("SELECT * FROM version_contracts");
      const written: string[] = [];
      await moveOldContracts(
         watched((statement) => void written.push(statement)),
      );
      expect(written).toEqual([]);
      expect(await db.all("SELECT * FROM version_contracts")).toEqual(rows);
   });

   it("stopped inside, leaves each row as it was or moved, and the next open goes on", async () => {
      const versions = Array.from({ length: 60 }, (_, i) => `1.0.${i}`);
      for (const [i, version] of versions.entries()) {
         await publish(version);
         await rowBefore(
            keyOf(version),
            i % 2 ? wholeOf(OLD) : { contract: OLD },
         );
      }
      const all = async () =>
         Promise.all(versions.map((v) => read0320(db, keyOf(v))));
      const wholes = (await all()).map(({ whole }) => whole);
      for (const stopAt of [1, 2, 55]) {
         let updates = 0;
         await expect(
            moveOldContracts(
               watched(() => {
                  if (++updates === stopAt) throw new Error("stopped");
               }),
            ),
         ).rejects.toThrow("stopped");
         const now = await all();
         expect(now.map(({ whole }) => whole)).toEqual(wholes);
         for (const { whole, old } of now) {
            // Else 0.32.0 captures it again.
            if (!whole) expect(old!.contract).toBe(OLD);
         }
      }
      await initializeSchema(db);
      for (const [i, version] of versions.entries()) {
         expect(await oldColumn(keyOf(version))).toBe(i % 2 ? null : OLD);
         expect(
            (await repo.getVersionContract(...keyOf(version)))?.contract,
         ).toBe(i % 2 ? '{"a":1}' : OLD);
      }
   });
});

/** The store, with `onUpdate` called before each UPDATE of a transaction. */
function watched(onUpdate: (statement: string) => void): CatalogDriver {
   return new Proxy(db, {
      get(target, prop) {
         if (prop === "transaction") {
            return (fn: (tx: CatalogQueries) => Promise<unknown>) =>
               target.transaction((tx) =>
                  fn({
                     all: (q, p) => tx.all(q, p),
                     get: (q, p) => tx.get(q, p),
                     run: async (q, p) => {
                        onUpdate(q);
                        await tx.run(q, p);
                     },
                  }),
               );
         }
         const value = Reflect.get(target, prop) as unknown;
         return typeof value === "function"
            ? (value.bind(target) as unknown)
            : value;
      },
   });
}

describe("to 0.32.0 and back", () => {
   const text = '{"a":1}';
   const named = {
      file: HOSTS,
      hash: "hosts-hash",
      location: "/roots/c.json",
      inputsHash: "inputs-1",
   };
   const whole = { text, inputsHash: "inputs-1", capturedAt: new Date(AT) };

   for (const [what, options] of [
      ["captured whole", { wholeContract: whole }],
      [
         "captured whole, with a location",
         {
            contractLocation: "/roots/c.json",
            wholeContract: whole,
         },
      ],
      ["named by its host", { namedContract: named }],
      [
         "named by its host and not whole",
         {
            namedContract: { ...named, inputsHash: null },
            captureRequests: "[1]",
         },
      ],
      ["captured and not whole", { capturedContract: { contract: text } }],
      ["with a location alone", { contractLocation: "/roots/c.json" }],
      ["not captured to the end", { captureRequests: "[1]" }],
   ] as [string, PublishedContract][]) {
      it(`a version ${what} is the same there`, async () => {
         await publish("1.0.0", options);
         const there = await read0320(db, KEY);
         expect(there.whole).toEqual(
            await repo.getWholeVersionContract(...KEY),
         );
         expect(there.requests).toBe(await repo.getCaptureRequests(...KEY));
         const here = await repo.getVersionContract(...KEY);
         expect(there.old!.contractLocation).toBe(here!.contractLocation);
         if (!there.whole) expect(there.old).toEqual(here);
         // An open of this release changes none of it.
         const rows = await db.all("SELECT * FROM version_contracts");
         await initializeSchema(db);
         expect(await db.all("SELECT * FROM version_contracts")).toEqual(rows);
      });
   }

   it("a contract that 0.32.0 found whole is whole here", async () => {
      await publish("1.0.0", { capturedContract: { contract: OLD } });
      await keepWhole0320(db, KEY, "content-1", OLD, "inputs-2");
      expect(await oldColumn()).toBe(OLD);
      await initializeSchema(db);
      expect(await oldColumn()).toBeNull();
      expect(await repo.getWholeVersionContract(...KEY)).toMatchObject({
         ...contractFileOf(OLD),
         inputsHash: "inputs-2",
      });
   });

   it("a capture that 0.32.0 makes over a moved one is the contract here", async () => {
      await publish();
      await rowBefore(KEY, { contract: OLD }, false);
      await initializeSchema(db);
      const later = '{ "b": 3 }';
      await putCaptured0320(db, KEY, "content-1", later);
      await initializeSchema(db);
      expect((await repo.getVersionContract(...KEY))?.contract).toBe(later);
      expect((await read0320(db, KEY)).old?.contract).toBe(later);
   });

   it("a contract that is not whole stays when 0.32.0 empties the new column", async () => {
      await publish("1.0.0", { capturedContract: { contract: OLD } });
      await putRequests0320(db, KEY, "content-1", "[2]");
      expect(await repo.getVersionContract(...KEY)).toMatchObject({
         contract: null,
      });
      await initializeSchema(db);
      expect((await repo.getVersionContract(...KEY))?.contract).toBe(OLD);
      expect(await repo.getCaptureRequests(...KEY)).toBe("[2]");
   });
});

describe("a store that a later release dropped the old column from", () => {
   const { inputs_hash: _, ...hostsPart } = wholeOf(OLD, true);
   const reads = async () => ({
      whole: await repo.getWholeVersionContract(...KEY),
      row: await repo.getVersionContract(...KEY),
      requests: await repo.getCaptureRequests(...KEY),
      hash: (
         await db.get<{ contract_hash: string }>(
            `SELECT contract_hash FROM version_contracts WHERE ${WHERE}`,
            [...KEY],
         )
      )?.contract_hash,
   });
   for (const [what, columns] of [
      ["whole", wholeOf(OLD)],
      ["not whole", { contract: OLD, capture_requests: "[1]" }],
      [
         "a host's and not whole, beside an earlier text",
         { ...hostsPart, capture_requests: "[1]" },
      ],
   ] as const) {
      for (const isOpenedBefore of [true, false]) {
         it(`reads a contract that is ${what} as before the drop, ${isOpenedBefore ? "moved by an open" : "straight from 0.32.x"}`, async () => {
            await publish();
            await rowBefore(KEY, columns);
            if (isOpenedBefore) await initializeSchema(db);
            await db.transaction(async (tx) => {
               await emptyOldContracts(tx);
               await tx.run(
                  "ALTER TABLE version_contracts DROP COLUMN contract",
               );
            });
            const after = await reads();
            await initializeSchema(db);
            expect(await reads()).toEqual(after);
            // What an open alone makes of the same row.
            await db.run(
               "ALTER TABLE version_contracts ADD COLUMN contract VARCHAR",
            );
            await db.run(`DELETE FROM version_contracts WHERE ${WHERE}`, [
               ...KEY,
            ]);
            await rowBefore(KEY, columns);
            await initializeSchema(db);
            expect(after).toEqual(await reads());
            expect(after.whole !== null || after.requests === "[1]").toBe(true);
         });
      }
   }

   it("is opened, read and written", async () => {
      await publish("1.0.0", {
         wholeContract: {
            text: '{"a":1}',
            inputsHash: "inputs-1",
            capturedAt: null,
         },
      });
      await db.run("ALTER TABLE version_contracts DROP COLUMN contract");
      await initializeSchema(db);
      expect(await repo.getWholeVersionContract(...KEY)).toMatchObject(
         captured,
      );
      await putContractLocation(db, KEY, "/roots/c", "content-1");
      expect(await repo.getWholeVersionContract(...KEY)).toMatchObject(
         captured,
      );

      await publish("2.0.0", { capturedContract: { contract: OLD } });
      const other = keyOf("2.0.0");
      expect((await repo.getVersionContract(...other))?.contract).toBe(OLD);
      expect(await repo.putCaptureRequests(...other, "content-1", "[1]")).toBe(
         true,
      );
      const kept = await repo.keepWholeVersionContract(...other, "content-1", {
         text: OLD,
         inputsHash: "inputs-2",
         capturedAt: null,
      });
      expect(kept).toMatchObject(contractFileOf(OLD));
   });
});
