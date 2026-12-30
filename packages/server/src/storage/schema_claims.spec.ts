// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The `schema_claims` table through the repository, on DuckDB always and on
// Postgres when PUBLISHER_TEST_POSTGRES_URL names a superuser URL (the spec
// creates a database of its own and drops it), where two servers' connections
// also race for one schema.

import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { randomBytes } from "node:crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { Client } from "pg";
import type {
   OwnedSchema,
   ResourceRepository,
   SchemaClaim,
} from "./DatabaseInterface";
import type { components } from "../api";
import { catalogHash } from "../service/connections/types";
import { destinationSchemaKey } from "../service/connections/destination_overlap";
import { installSettings } from "../test_helpers/settings_env";
import { createDuckDBRepository } from "./duckdb/DuckDBRepository";
import { PostgresCatalogDriver } from "./postgres/PostgresCatalogDriver";
import { StorageManager } from "./StorageManager";

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

/** Schemas each race runs over: one alone may not interleave. */
const ROUNDS = 50;

type SchemaIn = Pick<
   SchemaClaim,
   "environmentId" | "catalog" | "schemaName"
> & { databaseName: string };

const unique = () => Math.random().toString(36).slice(2, 10);

const lake = (
   postgresConnection: components["schemas"]["PostgresConnection"],
) => ({ catalog: { postgresConnection } });

/** A schema of a catalog no other test names, for a new environment to claim. */
async function schemaIn(repo: ResourceRepository): Promise<SchemaIn> {
   const env = await repo.createEnvironment({
      name: `env-${unique()}`,
      path: "/tmp/env",
   });
   const databaseName = unique();
   return {
      environmentId: env.id,
      databaseName,
      catalog: catalogHash(lake({ host: "pg", databaseName }))!,
      schemaName: "raw_shop",
   };
}

/** `packageName`'s claim of a schema that holds no table but pipelines'. */
function claimOf(
   key: SchemaIn,
   packageName: string,
   over: Partial<SchemaClaim> = {},
): SchemaClaim {
   return {
      ...key,
      packageName,
      takeUnowned: true,
      ...over,
   };
}

const ownerOf = async (repo: ResourceRepository, key: SchemaIn) =>
   (await repo.getSchemaOwner(key))?.packageName ?? null;

/** Who owns the schema after `claim`, by package. */
const claimed = async (repo: ResourceRepository, claim: SchemaClaim) =>
   (await repo.claimSchema(claim))?.packageName ?? null;

/** A list of one storage destination building into the schema, spelled in another case, of the catalog `connection` reaches. */
const buildingInto = (
   { databaseName, schemaName }: Pick<SchemaIn, "databaseName" | "schemaName">,
   connection: components["schemas"]["PostgresConnection"] = {
      host: "pg",
      databaseName,
   },
) => ({
   storageDestinations: [
      {
         name: "dest",
         type: "ducklake",
         config: {
            name: "dest",
            type: "ducklake",
            ducklakeConnection: {
               ...lake(connection),
               destinationSchema: schemaName.toUpperCase(),
            },
         },
      },
   ],
});

/** Run `work` with the store sealing its secrets under a key no later read has. */
async function underLostKey(work: () => Promise<unknown>): Promise<void> {
   const { restore } = installSettings({
      env: { PUBLISHER_STORE_SECRETS_KEY: randomBytes(32).toString("base64") },
   });
   try {
      await work();
   } finally {
      restore();
   }
}

/** Delete the environment as a release that knows no claims does: its claims stay. */
const deleteRowAlone = (sm: StorageManager, { environmentId }: SchemaIn) =>
   sm
      .getCatalogDriver()
      .run("DELETE FROM environments WHERE id = ?", [environmentId]);

/**
 * Race two claims, each through its own store, for each of {@link ROUNDS}
 * schemas `held` may first give an owner: one owns it, and both are told so.
 */
async function race(
   stores: readonly [ResourceRepository, ResourceRepository],
   claims: readonly [SchemaClaim, SchemaClaim],
   held?: (key: Pick<SchemaIn, "catalog" | "schemaName">) => Promise<unknown>,
): Promise<void> {
   for (let round = 0; round < ROUNDS; round++) {
      const key = {
         catalog: claims[0].catalog,
         schemaName: `raw_${round}`,
      };
      await held?.(key);
      const answers = await Promise.all(
         claims.map((claim, i) => stores[i].claimSchema({ ...claim, ...key })),
      );
      const [first, second] = claims.map((claim) => ({
         environmentId: claim.environmentId,
         packageName: claim.packageName,
      }));
      expect([first, second]).toContainEqual(answers[0]!);
      expect({ round, told: answers[1] }).toEqual({ round, told: answers[0] });
      expect(await stores[0].getSchemaOwner(key)).toMatchObject(answers[0]!);
   }
}

/** The behaviour both stores share, against a fresh store from `open`. */
function claimsBehave(
   openStore: () => Promise<StorageManager>,
   /** A second server's repository over the store `sm` opened. */
   another: (sm: StorageManager) => Promise<ResourceRepository>,
): void {
   const open = async () => (await openStore()).getRepository();

   it("gives an unowned schema to the first claim, and answers the owner to every claim after", async () => {
      const repo = await open();
      const key = await schemaIn(repo);
      expect(await ownerOf(repo, key)).toBeNull();
      expect(await claimed(repo, claimOf(key, "a"))).toBe("a");
      expect(await claimed(repo, claimOf(key, "b"))).toBe("a");
      expect(await claimed(repo, claimOf(key, "a"))).toBe("a");
      expect(await ownerOf(repo, key)).toBe("a");
   });

   it("hands the schema over from the owner the claim names as released", async () => {
      const repo = await open();
      const key = await schemaIn(repo);
      await repo.claimSchema(claimOf(key, "a"));
      expect(await claimed(repo, claimOf(key, "b", { released: "a" }))).toBe(
         "b",
      );
      expect(
         await claimed(
            repo,
            claimOf(key, "c", { released: "b", takeUnowned: false }),
         ),
      ).toBe("c");
      expect(await ownerOf(repo, key)).toBe("c");
   });

   it("writes nothing for a claim that may not take an unowned schema, and answers an owner it does not release", async () => {
      const repo = await open();
      const key = await schemaIn(repo);
      const mayNot = { takeUnowned: false };
      expect(await claimed(repo, claimOf(key, "b", mayNot))).toBeNull();
      expect(await ownerOf(repo, key)).toBeNull();
      await repo.claimSchema(claimOf(key, "a"));
      expect(await claimed(repo, claimOf(key, "b", mayNot))).toBe("a");
   });

   it("changes nothing for a caller whose reading went stale: the package that claimed since keeps the schema", async () => {
      const repo = await open();
      // `a` read no owner, then the owner `gone`; `b` claimed after each reading.
      for (const released of [undefined, "gone"]) {
         const key = await schemaIn(repo);
         if (released) await repo.claimSchema(claimOf(key, released));
         expect(await claimed(repo, claimOf(key, "b", { released }))).toBe("b");
         expect(await claimed(repo, claimOf(key, "a", { released }))).toBe("b");
         expect(await ownerOf(repo, key)).toBe("b");
      }
   });

   it("lets two runs of one package that read the same released owner both claim: the second changes nothing", async () => {
      const repo = await open();
      const key = await schemaIn(repo);
      await repo.claimSchema(claimOf(key, "gone"));
      for (let run = 0; run < 2; run++) {
         expect(
            await claimed(repo, claimOf(key, "a", { released: "gone" })),
         ).toBe("a");
      }
   });

   it("keeps schemas, catalogs and environments apart, and a schema's case together", async () => {
      const repo = await open();
      const key = await schemaIn(repo);
      const other = {
         ...key,
         environmentId: (await schemaIn(repo)).environmentId,
         schemaName: "raw_crm",
      };
      const { catalog } = await schemaIn(repo);
      await repo.claimSchema(claimOf(key, "a"));
      for (const unowned of [other, { ...key, catalog }]) {
         expect(await ownerOf(repo, unowned)).toBeNull();
      }
      await repo.claimSchema(claimOf(other, "a"));
      const owned = (environmentId: string) =>
         repo
            .listOwnedSchemas(environmentId)
            .then((all: OwnedSchema[]) => all.map((o) => o.schemaName));
      expect(await owned(key.environmentId)).toEqual(["raw_shop"]);
      expect(await owned(other.environmentId)).toEqual(["raw_crm"]);
      expect(await ownerOf(repo, { ...key, schemaName: "RAW_Shop" })).toBe("a");
   });

   it("refuses every claim of another environment while the owner's exists, by whatever package it names", async () => {
      const repo = await open();
      const key = await schemaIn(repo);
      const { environmentId } = await schemaIn(repo);
      await repo.claimSchema(claimOf(key, "a"));
      const owner = { environmentId: key.environmentId, packageName: "a" };
      for (const claim of [
         claimOf(key, "a", { environmentId }),
         claimOf(key, "b", { environmentId, released: "a" }),
         claimOf(key, "b", {
            environmentId,
            released: "a",
            takeUnowned: false,
         }),
      ]) {
         expect(await repo.claimSchema(claim)).toEqual(owner);
      }
      expect(await repo.getSchemaOwner(key)).toMatchObject(owner);
      expect(await repo.listOwnedSchemas(environmentId)).toEqual([]);
   });

   it("is free again once the owner's environment is gone, its claim left behind", async () => {
      const sm = await openStore();
      const repo = sm.getRepository();
      const gone = await schemaIn(repo);
      const { environmentId } = await schemaIn(repo);
      const claim = claimOf(gone, "b", { environmentId });
      await repo.claimSchema(claimOf(gone, "a"));
      await deleteRowAlone(sm, gone);
      expect(await repo.getSchemaOwner(gone)).toBeNull();
      expect(
         await repo.claimSchema({ ...claim, takeUnowned: false }),
      ).toBeNull();
      expect(await claimed(repo, claim)).toBe("b");
      expect(await repo.getSchemaOwner(gone)).toMatchObject({
         environmentId,
         packageName: "b",
      });
   });

   it("goes to no package while any environment's destination builds into it, and to no destination once owned", async () => {
      const repo = await open();
      const key = await schemaIn(repo);
      const { environmentId: builder } = await schemaIn(repo);
      const list = buildingInto(key);
      await repo.applyEnvironmentChange(builder, list);
      const respelled = { ...key, schemaName: key.schemaName.toUpperCase() };
      for (const held of [key, respelled]) {
         expect(await repo.isDestinationSchema(held)).toBe(true);
         expect(await claimed(repo, claimOf(held, "a"))).toBeNull();
      }
      expect(await ownerOf(repo, key)).toBeNull();

      await repo.applyEnvironmentChange(builder, { storageDestinations: [] });
      expect(await repo.isDestinationSchema(key)).toBe(false);
      expect(await claimed(repo, claimOf(key, "a"))).toBe("a");
      for (const id of [builder, key.environmentId, ""]) {
         await expect(repo.applyEnvironmentChange(id, list)).rejects.toThrow(
            /^Storage destination "dest" builds into "raw_shop", a schema a #\(pipeline\) owns/,
         );
      }
      expect(await repo.listStorageDestinations(builder)).toEqual([]);
   });

   it("lets a destination build into a schema whose owner's environment an earlier release deleted", async () => {
      const sm = await openStore();
      const repo = sm.getRepository();
      const key = await schemaIn(repo);
      const { environmentId: builder } = await schemaIn(repo);
      expect(await claimed(repo, claimOf(key, "a"))).toBe("a");
      await deleteRowAlone(sm, key);
      await repo.applyEnvironmentChange(builder, buildingInto(key));
      expect(await repo.isDestinationSchema(key)).toBe(true);
   });

   it("refuses a destination whose settings do not tell its catalog, by the name of a schema a package owns", async () => {
      const repo = await open();
      const key = { ...(await schemaIn(repo)), schemaName: `raw_${unique()}` };
      const { environmentId: builder } = await schemaIn(repo);
      const unknown = { connectionString: "service=prod password=hunter2" };
      expect(await claimed(repo, claimOf(key, "a"))).toBe("a");
      await expect(
         repo.applyEnvironmentChange(builder, buildingInto(key, unknown)),
      ).rejects.toThrow(
         `Storage destination "dest" may build into "${key.schemaName}", a schema a #(pipeline) owns`,
      );
      const free = { ...key, schemaName: `raw_${unique()}` };
      await repo.applyEnvironmentChange(builder, buildingInto(free, unknown));
      await repo.deleteEnvironment(builder);
   });

   /** Run `check` on a schema another environment's destination, reached by `connection`, builds into by name; other tests may share the store, so the destination goes after. */
   async function whileBuiltInto(
      repo: ResourceRepository,
      connection: (
         key: SchemaIn,
      ) => components["schemas"]["PostgresConnection"],
      check: (key: SchemaIn) => Promise<unknown>,
      saving: (save: () => Promise<unknown>) => Promise<unknown> = (save) =>
         save(),
   ): Promise<void> {
      const key = { ...(await schemaIn(repo)), schemaName: `raw_${unique()}` };
      const { environmentId } = await schemaIn(repo);
      await saving(() =>
         repo.applyEnvironmentChange(
            environmentId,
            buildingInto(key, connection(key)),
         ),
      );
      try {
         await check(key);
      } finally {
         await repo.deleteEnvironment(environmentId);
      }
   }

   /** `key`'s schema goes to no package, whatever the catalog, and another schema does. */
   async function expectHeldByName(
      repo: ResourceRepository,
      key: SchemaIn,
   ): Promise<void> {
      const { catalog } = await schemaIn(repo);
      for (const held of [key, { ...key, catalog }]) {
         expect(await repo.isDestinationSchema(held)).toBe(true);
         expect(await claimed(repo, claimOf(held, "a"))).toBeNull();
      }
      const free = { ...key, schemaName: `raw_${unique()}` };
      expect(await repo.isDestinationSchema(free)).toBe(false);
      expect(await claimed(repo, claimOf(free, "a"))).toBe("a");
   }

   it("goes to no package while a destination whose settings do not tell its catalog names the schema", async () => {
      const repo = await open();
      await whileBuiltInto(
         repo,
         () => ({ connectionString: "service=prod password=hunter2" }),
         (key) => expectHeldByName(repo, key),
      );
   });

   it("goes to no package while a destination whose connection string no key opens names the schema", async () => {
      const repo = await open();
      await whileBuiltInto(
         repo,
         ({ databaseName }) => ({
            connectionString: `host=pg dbname=${databaseName} password=hunter2`,
         }),
         (key) => expectHeldByName(repo, key),
         underLostKey,
      );
   });

   it("goes to no package while a destination whose secret is lost, its host and database in plain settings, builds into it", async () => {
      const sm = await openStore();
      const repo = sm.getRepository();
      await whileBuiltInto(
         repo,
         ({ databaseName }) => ({
            host: "pg",
            databaseName,
            password: "hunter2",
         }),
         async (key) => {
            await sm
               .getCatalogDriver()
               .run(
                  "DELETE FROM secrets WHERE ref IN (SELECT secret_ref FROM storage_destinations)",
               );
            expect(await repo.isDestinationSchema(key)).toBe(true);
            expect(await claimed(repo, claimOf(key, "a"))).toBeNull();
            const { catalog } = await schemaIn(repo);
            expect(await claimed(repo, claimOf({ ...key, catalog }, "a"))).toBe(
               "a",
            );
         },
      );
   });

   it("stays its owner's, who claims it again after a destination was saved over it", async () => {
      const repo = await open();
      const key = await schemaIn(repo);
      const { environmentId } = await schemaIn(repo);
      await repo.claimSchema(claimOf(key, "a"));
      await repo.applyEnvironmentChange(environmentId, {
         ...buildingInto(key),
         configured: true,
      });
      expect(await repo.isDestinationSchema(key)).toBe(true);
      expect(await claimed(repo, claimOf(key, "a"))).toBe("a");
      expect(await claimed(repo, claimOf(key, "b"))).toBe("a");
   });

   it("throws for a claim when the store was not told where a destination builds", async () => {
      const sm = await openStore();
      const untold = createDuckDBRepository(sm.getCatalogDriver());
      const key = await schemaIn(untold);
      await sm
         .getRepository()
         .applyEnvironmentChange(key.environmentId, buildingInto(key));
      await expect(untold.claimSchema(claimOf(key, "a"))).rejects.toThrow(
         "not told where a destination builds",
      );
      expect(await ownerOf(untold, key)).toBeNull();
   });

   it("keeps its owner when a config load saves a destination that builds into it, which a load is told to leave out and every environment's request is refused", async () => {
      const repo = await open();
      const key = await schemaIn(repo);
      const { environmentId: builder } = await schemaIn(repo);
      const { environmentId: third } = await schemaIn(repo);
      const list = buildingInto(key);
      const [dest] = list.storageDestinations;
      const beside = buildingInto({ ...key, schemaName: "built" });
      const both = [dest, { ...beside.storageDestinations[0], name: "beside" }];
      expect(await repo.listOwnedDestinations(both)).toEqual([]);
      await repo.claimSchema(claimOf(key, "a"));
      await repo.applyEnvironmentChange(builder, { ...list, configured: true });
      expect(await claimed(repo, claimOf(key, "a"))).toBe("a");
      expect(await repo.listOwnedDestinations(both)).toEqual([
         {
            name: "dest",
            reason: expect.stringMatching(
               /^builds into "raw_shop", a schema a #\(pipeline\) owns/,
            ),
         },
      ]);
      for (const id of [builder, key.environmentId, third]) {
         await expect(repo.applyEnvironmentChange(id, list)).rejects.toThrow(
            /^Storage destination "dest" builds into "raw_shop", a schema a #\(pipeline\) owns/,
         );
      }
      for (const id of [key.environmentId, third]) {
         expect(await repo.listStorageDestinations(id)).toEqual([]);
      }

      await repo.releaseSchema(key, {
         environmentId: key.environmentId,
         packageName: "a",
      });
      expect(await repo.listOwnedDestinations(both)).toEqual([]);
      await repo.applyEnvironmentChange(builder, list);
   });

   it("goes to a package or to a destination, never both, when they are saved at once", async () => {
      const repo = await open();
      const landing = await schemaIn(repo);
      const { environmentId: builder } = await schemaIn(repo);
      for (let round = 0; round < ROUNDS; round++) {
         const key = { ...landing, schemaName: `raw_${round}` };
         const claim = () => claimed(repo, claimOf(key, "a"));
         const save = () =>
            repo.applyEnvironmentChange(builder, buildingInto(key)).then(
               () => true,
               () => false,
            );
         const saves = round % 2 ? [claim(), save()] : [save(), claim()];
         const outcomes = await Promise.all(saves);
         const [owner, built] = round % 2 ? outcomes : outcomes.reverse();
         expect({ round, both: owner !== null && built === true }).toEqual({
            round,
            both: false,
         });
         expect({ round, one: owner !== null || built === true }).toEqual({
            round,
            one: true,
         });
         expect(await ownerOf(repo, key)).toBe(owner as string | null);
      }
   });

   it("is released by the owner a caller read, and by no other", async () => {
      const repo = await open();
      const key = await schemaIn(repo);
      const other = await schemaIn(repo);
      await repo.claimSchema(claimOf(key, "a"));
      const holder = { environmentId: key.environmentId, packageName: "a" };
      for (const [stale, by] of [
         [key, { ...holder, packageName: "b" }],
         [key, { ...holder, environmentId: other.environmentId }],
         [{ ...key, schemaName: "raw" }, holder],
         [{ ...key, catalog: other.catalog }, holder],
      ] as const) {
         await repo.releaseSchema(stale, by);
         expect(await ownerOf(repo, key)).toBe("a");
      }
      await repo.releaseSchema({ ...key, schemaName: "RAW_SHOP" }, holder);
      expect(await ownerOf(repo, key)).toBeNull();
      await repo.releaseSchema(key, holder);
      expect(await claimed(repo, claimOf(other, "z", key))).toBe("z");
   });

   it("names its owner's environment", async () => {
      const repo = await open();
      const key = await schemaIn(repo);
      await repo.claimSchema(claimOf(key, "a"));
      expect(await repo.getSchemaOwner(key)).toEqual({
         environmentId: key.environmentId,
         environmentName: (await repo.getEnvironmentById(key.environmentId))!
            .name,
         packageName: "a",
      });
   });

   for (const [what, held] of [
      ["with no owner", false],
      ["whose owner's environment is gone", true],
   ] as const) {
      it(`goes to one of two environments that claim it at once, ${what}`, async () => {
         const sm = await openStore();
         const repo = sm.getRepository();
         const key = await schemaIn(repo);
         const second = await schemaIn(repo);
         const gone = await schemaIn(repo);
         await deleteRowAlone(sm, gone);
         await race(
            [repo, await another(sm)],
            [
               claimOf(key, "app"),
               claimOf({ ...second, catalog: key.catalog }, "app"),
            ],
            held
               ? (schema) =>
                    sm
                       .getCatalogDriver()
                       .run(
                          "INSERT INTO schema_claims (catalog, schema_name, environment_id, package_name) VALUES (?, ?, ?, 'old')",
                          [
                             schema.catalog,
                             schema.schemaName,
                             gone.environmentId,
                          ],
                       )
               : undefined,
         );
      });
   }

   it("is stored under the digest every release makes of its catalog", async () => {
      const sm = await openStore();
      const repo = sm.getRepository();
      const key = {
         ...(await schemaIn(repo)),
         catalog: catalogHash(lake({ host: "pg", databaseName: "shop" }))!,
      };
      const stored =
         "26206a1e7783740c23a0246e86b0b467563cbeb8207c04bb17db65d82372c837";
      await sm
         .getCatalogDriver()
         .run(
            "INSERT INTO schema_claims (catalog, schema_name, environment_id, package_name) VALUES (?, ?, ?, 'a')",
            [stored, key.schemaName, key.environmentId],
         );
      expect(await ownerOf(repo, key)).toBe("a");
      await repo.releaseSchema(key, { ...key, packageName: "a" });
      expect(await claimed(repo, claimOf(key, "b"))).toBe("b");
      expect(
         await sm
            .getCatalogDriver()
            .all("SELECT catalog FROM schema_claims WHERE environment_id = ?", [
               key.environmentId,
            ]),
      ).toEqual([{ catalog: stored }]);
   });

   it("goes with its environment, and no other's", async () => {
      const sm = await openStore();
      const repo = sm.getRepository();
      const key = await schemaIn(repo);
      const kept = await schemaIn(repo);
      await repo.claimSchema(claimOf(key, "a"));
      await repo.claimSchema(claimOf(kept, "a"));
      await repo.deleteEnvironment(key.environmentId);
      expect(
         await sm
            .getCatalogDriver()
            .all(
               "SELECT environment_id FROM schema_claims WHERE environment_id IN (?, ?)",
               [key.environmentId, kept.environmentId],
            ),
      ).toEqual([{ environment_id: kept.environmentId }]);
   });
}

describe("schema claims (DuckDB)", () => {
   const managers: StorageManager[] = [];
   const open = async () => {
      const sm = new StorageManager(
         {
            type: "duckdb",
            duckdb: { path: ":memory:" },
         },
         {},
         destinationSchemaKey,
      );
      managers.push(sm);
      await sm.initialize();
      return sm;
   };
   afterEach(async () => {
      for (const m of managers.splice(0)) await m.close();
   });
   // One process owns the file, so a second repository shares its connection.
   claimsBehave(open, async (sm) =>
      createDuckDBRepository(
         sm.getCatalogDriver(),
         undefined,
         destinationSchemaKey,
      ),
   );
});

describe.skipIf(!PG_URL)("schema claims (Postgres)", () => {
   const database = `schema_claims_spec_${Date.now()}`;
   let postgresUrl: string;
   const managers: StorageManager[] = [];
   const drivers: PostgresCatalogDriver[] = [];
   const dirs: string[] = [];

   async function admin(sql: string): Promise<void> {
      const c = new Client({ connectionString: PG_URL });
      await c.connect();
      try {
         await c.query(sql);
      } finally {
         await c.end();
      }
   }

   beforeAll(async () => {
      await admin(`CREATE DATABASE ${database}`);
      const url = new URL(PG_URL!);
      url.pathname = `/${database}`;
      postgresUrl = url.toString();
   });

   afterEach(async () => {
      for (const d of drivers.splice(0)) await d.close();
      for (const m of managers.splice(0)) await m.close();
   });

   afterAll(async () => {
      await admin(`DROP DATABASE IF EXISTS ${database} WITH (FORCE)`);
      for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
   });

   const open = async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "claims-pg-"));
      dirs.push(dir);
      const sm = new StorageManager(
         {
            type: "duckdb",
            duckdb: { path: path.join(dir, "publisher.db") },
            postgresUrl,
         },
         {},
         destinationSchemaKey,
      );
      managers.push(sm);
      await sm.initialize();
      return sm;
   };
   const another = async () => {
      const driver = new PostgresCatalogDriver(postgresUrl);
      drivers.push(driver);
      return createDuckDBRepository(driver, undefined, destinationSchemaKey);
   };
   claimsBehave(open, another);

   /** Race two packages of one environment, a connection each, for a schema with no owner or one both read as `released`. */
   async function racePackages(released?: string): Promise<void> {
      const repo = (await open()).getRepository();
      const key = await schemaIn(repo);
      await race(
         [await another(), await another()],
         [claimOf(key, "a", { released }), claimOf(key, "b", { released })],
         released
            ? (schema) =>
                 repo.claimSchema(claimOf({ ...key, ...schema }, released))
            : undefined,
      );
   }

   it("lets one of two packages that claim first at once own the schema, and tells the other who does", () =>
      racePackages());

   it("lets one of two packages take over a schema whose owner both read as released", () =>
      racePackages("gone"));
});
