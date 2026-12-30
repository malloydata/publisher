// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setSystemTime,
} from "bun:test";
import { openSpecCatalog } from "../../test_helpers/spec_catalog";
import type { CatalogDriver, CatalogQueries } from "../catalog_driver";
import type { CredentialInput, ResourceRepository } from "../DatabaseInterface";
import { sweepOrphanSecrets } from "../secrets";
import { STORE_MARK_ENVIRONMENT } from "../store_mark";
import { createDuckDBRepository } from "./DuckDBRepository";
import { CredentialRepository } from "./CredentialRepository";

let close: () => Promise<void>;
let db: CatalogDriver;
let repository: ResourceRepository;
let credentialRepository: CredentialRepository;
let environmentId: string;

beforeEach(async () => {
   // On this run's backend (PUBLISHER_TEST_CATALOG): DuckDB, or Postgres.
   const catalog = await openSpecCatalog();
   close = catalog.close;
   db = catalog.db;
   repository = createDuckDBRepository(db);
   credentialRepository = new CredentialRepository(db);
   environmentId = (
      await repository.createEnvironment({ name: "env", path: "/tmp/env" })
   ).id;
});
afterEach(async () => {
   await close().catch(() => undefined);
});

async function readCredential(id: string, name: string) {
   const list = await repository.listCredentials(id);
   return list.find((credential) => credential.name === name) ?? null;
}

const settings = (host = "api.example.com"): CredentialInput["settings"] => ({
   hosts: [host],
   methods: ["GET"],
   auth: { type: "bearer" },
});

const credential = (name: string, secret = "s1"): CredentialInput => ({
   name,
   settings: settings(),
   secrets: { token: secret },
});

/** Makes the environment's credentials exactly this list, as a push does. */
function seed(list: CredentialInput[], environment = "env") {
   return credentialRepository.update(environment, () => list);
}

async function credentialRows(): Promise<number> {
   const [row] = await db.all<{ n: number }>(
      "SELECT count(*) AS n FROM credentials",
   );
   return Number(row.n);
}

async function secretRows(): Promise<
   { ref: string; ciphertext: string; updated_at: unknown }[]
> {
   return db.all(
      "SELECT ref, ciphertext, updated_at FROM secrets ORDER BY ref",
   );
}

describe("a credential's secrets", () => {
   it("land in the secrets table as one row, and nowhere in the credential's own", async () => {
      await seed([credential("a", "hunter2-secret")]);
      const rows = await secretRows();
      expect(rows).toHaveLength(1);
      expect(rows[0].ref).toBe(`credentials/${environmentId}/a`);
      expect(JSON.parse(rows[0].ciphertext)).toEqual({
         token: "hunter2-secret",
      });
      const [row] = await db.all<Record<string, unknown>>(
         "SELECT * FROM credentials",
      );
      expect(
         JSON.stringify(row, (_k, v) =>
            typeof v === "bigint" ? String(v) : v,
         ),
      ).not.toContain("hunter2-secret");
      expect(row.secret_ref).toBe(rows[0].ref);
      expect(Object.keys(row)).not.toContain("secrets");
   });

   it("are deleted with the credential, with every credential the environment holds, and when cleared", async () => {
      await seed([credential("a"), credential("b"), credential("c")]);
      expect(await secretRows()).toHaveLength(3);
      await seed([
         credential("a"),
         { ...credential("b"), secrets: {} },
         credential("c"),
      ]);
      expect((await secretRows()).map((r) => r.ref)).toEqual([
         `credentials/${environmentId}/a`,
         `credentials/${environmentId}/c`,
      ]);
      expect(
         (
            await db.all("SELECT secret_ref FROM credentials WHERE name = 'b'")
         )[0],
      ).toEqual({
         secret_ref: null,
      });
      await seed([credential("a")]);
      expect(await secretRows()).toHaveLength(1);
      await repository.deleteEnvironment(environmentId);
      expect(await secretRows()).toHaveLength(0);
   });

   it("are read only through the credential's own ref, never one pointed at another row's", async () => {
      await seed([credential("a", "made-up-a"), credential("b", "made-up-b")]);
      await db.run("UPDATE credentials SET secret_ref = ? WHERE name = 'b'", [
         `credentials/${environmentId}/a`,
      ]);
      const [a, b] = await credentialRepository.list(environmentId);
      expect(a.secrets).toEqual({ token: "made-up-a" });
      expect(a.secretsUnreadable).toBeUndefined();
      expect(b.secrets).toEqual({});
      expect(b.secretsUnreadable).toBe(true);
   });

   it("are kept by the orphan sweep for a live credential, and removed for one whose row is gone", async () => {
      await seed([credential("live")]);
      await db.run(
         "INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at) VALUES (?, '{}', NULL, now(), now())",
         [`credentials/${environmentId}/gone`],
      );
      await sweepOrphanSecrets(db);
      expect((await secretRows()).map((r) => r.ref)).toEqual([
         `credentials/${environmentId}/live`,
      ]);
      expect((await readCredential(environmentId, "live"))?.secrets).toEqual({
         token: "s1",
      });
   });

   it("go, with the credential, when the release before deleted its environment alone: the next open sweeps both", async () => {
      await seed([credential("a"), credential("b")]);
      // As that release deletes: the environment row, and no credential it does not know of.
      await db.run("DELETE FROM environments WHERE id = ?", [environmentId]);
      expect(await credentialRows()).toBe(2);
      expect(await secretRows()).toHaveLength(2);
      await sweepOrphanSecrets(db);
      expect(await credentialRows()).toBe(0);
      expect(await secretRows()).toHaveLength(0);
   });

   it("of a sync added by the release before, after a rollback, go at the next open with its row and an orphaned connection secret, and only the store's mark stays", async () => {
      const secret = (ref: string) =>
         db.run(
            "INSERT INTO secrets (ref, ciphertext, key_id, created_at, updated_at) VALUES (?, '{}', NULL, now(), now())",
            [ref],
         );
      await seed([credential("live")]);
      // As that release writes a sync: its row and its secret.
      for (const environment of [environmentId, "no-such-environment"]) {
         await db.run(
            "INSERT INTO syncs (environment_id, name, source, package_name, settings, secret_ref, created_at, updated_at) VALUES (?, 'old', 'builtin:url', 'shop', '{}', ?, now(), now())",
            [environment, `syncs/${environmentId}/old`],
         );
      }
      await secret(`syncs/${environmentId}/old`);
      await secret("connections/gone");

      await sweepOrphanSecrets(db);

      expect((await secretRows()).map((r) => r.ref)).toEqual([
         `credentials/${environmentId}/live`,
      ]);
      expect(await db.all("SELECT environment_id FROM syncs")).toEqual([
         { environment_id: STORE_MARK_ENVIRONMENT },
      ]);
   });

   it("are not rewritten by a push that echoes them, and are by one that changes them", async () => {
      // Each write stamps its own moment, so a rewrite shows however fast the writes run.
      setSystemTime(new Date("2026-01-01T00:00:00.000Z"));
      try {
         await seed([credential("a")]);
         const [first] = await secretRows();
         setSystemTime(new Date("2026-01-01T00:00:01.000Z"));
         await seed([credential("a")]);
         expect((await secretRows())[0].updated_at).toEqual(first.updated_at);
         setSystemTime(new Date("2026-01-01T00:00:02.000Z"));
         await seed([credential("a", "rotated-secret")]);
         const [rotated] = await secretRows();
         expect(JSON.parse(rotated.ciphertext)).toEqual({
            token: "rotated-secret",
         });
         expect(rotated.updated_at).not.toEqual(first.updated_at);
      } finally {
         setSystemTime();
      }
   });

   it("are read as plaintext when a release before encryption wrote plaintext over a sealed row, which keeps its key_id", async () => {
      await seed([credential("a")]);
      await db.run("UPDATE secrets SET key_id = 'k1'");
      expect((await readCredential(environmentId, "a"))?.secrets).toEqual({
         token: "s1",
      });
   });

   it("are not read when a credential has none", async () => {
      await seed([{ ...credential("a"), secrets: {} }]);
      expect(await secretRows()).toHaveLength(0);
      expect((await readCredential(environmentId, "a"))?.secrets).toEqual({});
   });
});

describe("credentials storage", () => {
   it("stores an environment's credentials, read back by name and listed", async () => {
      await seed([credential("b"), credential("a")]);
      expect(
         (await repository.listCredentials(environmentId)).map((s) => s.name),
      ).toEqual(["a", "b"]);
      expect(await readCredential(environmentId, "a")).toMatchObject({
         environmentId,
         name: "a",
         settings: settings(),
         secrets: { token: "s1" },
      });
      expect(await readCredential(environmentId, "nope")).toBeNull();
   });

   it("replaces the list: updates a kept credential in place, adds new ones, drops the rest", async () => {
      await seed([credential("a"), credential("b")]);
      const first = await readCredential(environmentId, "a");
      await seed([credential("a", "s2"), credential("c")]);
      expect(
         (await repository.listCredentials(environmentId)).map((s) => s.name),
      ).toEqual(["a", "c"]);
      const kept = await readCredential(environmentId, "a");
      expect(kept?.secrets).toEqual({ token: "s2" });
      expect(kept?.createdAt).toEqual(first?.createdAt);
      await seed([]);
      expect(await repository.listCredentials(environmentId)).toEqual([]);
      // The row, and so its secrets, is gone.
      expect(await credentialRows()).toBe(0);
   });

   it("keeps one environment's credentials apart from another's, under one name", async () => {
      const other = await repository.createEnvironment({
         name: "other",
         path: "/tmp/other",
      });
      await seed([credential("shared", "for-env")]);
      await seed([credential("shared", "for-other")], "other");
      expect((await readCredential(environmentId, "shared"))?.secrets).toEqual({
         token: "for-env",
      });
      expect((await readCredential(other.id, "shared"))?.secrets).toEqual({
         token: "for-other",
      });
   });

   it("is removed with its environment", async () => {
      await seed([credential("a")]);
      await repository.deleteEnvironment(environmentId);
      expect(await credentialRows()).toBe(0);
   });

   it("a recreated environment does not inherit the old one's credentials", async () => {
      await seed([credential("a")]);
      await repository.deleteEnvironment(environmentId);
      const again = await repository.createEnvironment({
         name: "env",
         path: "/tmp/env",
      });
      expect(await repository.listCredentials(again.id)).toEqual([]);
   });

   it("leaves the row alone for a write that changes nothing, and moves it for a changed field", async () => {
      await seed([credential("a")]);
      const read = async () => (await readCredential(environmentId, "a"))!;
      const before = await read();
      // Key order in the settings is not a change.
      const reordered = {
         auth: { type: "bearer" as const },
         methods: ["GET" as const],
         hosts: ["api.example.com"],
      };
      await seed([{ ...credential("a"), settings: reordered }]);
      expect((await read()).updatedAt).toEqual(before.updatedAt);
      expect((await read()).revision).toBe(1);

      await seed([
         { ...credential("a"), settings: settings("other.example.com") },
      ]);
      const moved = await read();
      expect(moved.settings.hosts).toEqual(["other.example.com"]);
      expect(moved.createdAt).toEqual(before.createdAt);
      expect(moved.revision).toBe(2);
   });

   it("reads a credential's row and its secrets as one, whatever write lands between the two reads", async () => {
      await seed([credential("a", "old-secret")]);
      const reached = Promise.withResolvers<void>();
      const release = Promise.withResolvers<void>();
      let paused = false;
      // Holds the first read of a credential's row until the test lets it go, as a slow catalog would.
      const holding = (q: CatalogQueries): CatalogQueries => ({
         run: (sql, params) => q.run(sql, params),
         get: (sql, params) => q.get(sql, params),
         all: async <T>(sql: string, params?: unknown[]) => {
            const rows = await q.all<T>(sql, params);
            if (!paused && /FROM credentials/.test(sql)) {
               paused = true;
               reached.resolve();
               await release.promise;
            }
            return rows;
         },
      });
      const slow = Object.assign(Object.create(db) as CatalogDriver, {
         ...holding(db),
         transaction: <T>(fn: (tx: CatalogQueries) => Promise<T>) =>
            db.transaction((tx) => fn(holding(tx))),
      });
      const reading = new CredentialRepository(slow).list(environmentId);
      await reached.promise;
      // Started while the read is held, so it lands between the read's two statements, or after the read.
      const writing = seed([
         {
            ...credential("a", "new-secret"),
            settings: settings("other.example.com"),
         },
      ]);
      release.resolve();
      const [listed] = await Promise.all([reading, writing]);
      expect([listed[0].settings.hosts, listed[0].secrets]).toEqual([
         ["api.example.com"],
         { token: "old-secret" },
      ]);
   });

   describe("update", () => {
      it("hands decide the stored credentials, writes what it returns, and names what that changed", async () => {
         await seed([credential("a"), credential("c")]);
         let seen: string[] = [];
         const changed = await credentialRepository.update("env", (current) => {
            seen = current.map((s) => s.name);
            return [credential("b"), credential("c")];
         });
         expect(changed).toEqual(["a", "b"]);
         expect(seen).toEqual(["a", "c"]);
         expect(
            (await repository.listCredentials(environmentId)).map(
               (s) => s.name,
            ),
         ).toEqual(["b", "c"]);
      });

      it("writes nothing, and says so, for an environment with no row", async () => {
         expect(await seed([credential("a")], "nope")).toBeUndefined();
         expect(await credentialRows()).toBe(0);
      });

      it("writes nothing when decide throws", async () => {
         await seed([credential("a")]);
         await expect(
            credentialRepository.update("env", () => {
               throw new Error("refused");
            }),
         ).rejects.toThrow("refused");
         expect(await repository.listCredentials(environmentId)).toHaveLength(
            1,
         );
      });

      it("reads inside its transaction: a call started right after another sees what that one wrote", async () => {
         const seen: string[][] = [];
         const decide = (name: string) => (current: { name: string }[]) => {
            seen.push(current.map((s) => s.name));
            return [credential(name)];
         };
         // Neither is awaited before the other starts.
         await Promise.all([
            credentialRepository.update("env", decide("first")),
            credentialRepository.update("env", decide("second")),
         ]);
         expect(seen).toEqual([[], ["first"]]);
      });
   });
});
