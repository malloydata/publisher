// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Schema drift under a published version on Postgres (docs/schema-drift.md,
 * the service design's §2 rows): a column dropped, a table dropped and a
 * grant revoked, each refusing only the sources that read what changed, the
 * rest serving. The version's connection logs in as its own role, so a
 * `REVOKE SELECT` from that role is the revoked grant. Skipped unless
 * PUBLISHER_TEST_POSTGRES_URL names a server this test may create roles and
 * schemas on.
 */
import {
   afterAll,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import { randomBytes } from "crypto";
import * as fs from "fs";
import * as path from "path";
import { Client } from "pg";
import { RefusedPartError } from "../errors";
import type { DuckDBConnection } from "../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../storage/DatabaseInterface";
import {
   disposeTempStorage,
   openTempStorage,
} from "../test_helpers/temp_storage";
import { writePackageFiles } from "../test_helpers/temp_package";
import { unrecordedAudit } from "./access_record";
import { Environment } from "./environment";
import type { Package } from "./package";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const SCHEMA = "drift_fixture";
const ROLE = "drift_reader";
const PASSWORD = randomBytes(12).toString("hex");
const PKG = "sales";

const MODEL = [
   "source: orders is warehouse.table('drift_fixture.orders') extend {",
   "  dimension: d is discount",
   "}",
   "source: users is warehouse.table('drift_fixture.users')",
   "source: by_user is users extend {",
   "  join_many: o is orders on id = o.user_id",
   "}",
   "",
].join("\n");

describe.skipIf(!POSTGRES_URL)(
   "a published version whose Postgres tables change under it",
   () => {
      let admin: Client;
      let root: string;
      let db: DuckDBConnection;
      let repo: ResourceRepository;
      let env: Environment;

      /** `by_user`'s join, read through (`o.d`, or any row of `o`) or not. */
      async function joined(pkg: Package, read: string) {
         return pkg.getModel("model.malloy")!.runQuery(unrecordedAudit(), {
            query: `run: by_user -> { ${read} }`,
         });
      }

      async function count(pkg: Package, source: string): Promise<number> {
         const result = await pkg
            .getModel("model.malloy")!
            .runQuery(unrecordedAudit(), {
               query: `run: ${source} -> { aggregate: c is count() }`,
            });
         return Number(
            (result as unknown as { compactResult: { c: number }[] })
               .compactResult[0].c,
         );
      }

      async function alterRegionCollation(): Promise<void> {
         await admin.query(`DROP COLLATION IF EXISTS ${SCHEMA}.ci`);
         await admin.query(
            `CREATE COLLATION ${SCHEMA}.ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`,
         );
         await admin.query(
            `ALTER TABLE ${SCHEMA}.users ALTER COLUMN region TYPE text COLLATE ${SCHEMA}.ci`,
         );
      }

      async function published(
         model = MODEL,
         more: Record<string, string> = {},
      ): Promise<Package> {
         const location = path.join(root, "source");
         writePackageFiles(
            location,
            { "model.malloy": model, ...more },
            { manifest: { name: PKG, version: "1.0.0" } },
         );
         const { loaded } = await env
            .getVersionService()!
            .publish(
               PKG,
               async (staging) =>
                  fs.promises.cp(location, staging, { recursive: true }),
               { sourceLocation: location, promotion: "on-publish" },
            );
         expect(loaded.getLoadFindings()).toEqual([]);
         return loaded;
      }

      const recheck = () => env.getVersionService()!.recheck(PKG, "1.0.0");

      beforeAll(async () => {
         admin = new Client({ connectionString: POSTGRES_URL });
         await admin.connect();
      });

      afterAll(async () => {
         await admin.query(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`);
         await admin.query(`DROP OWNED BY ${ROLE}`).catch(() => {});
         await admin.query(`DROP ROLE IF EXISTS ${ROLE}`).catch(() => {});
         await admin.end();
      });

      beforeEach(async () => {
         await env?.closeAllConnections().catch(() => {});
         if (root) await disposeTempStorage({ db, root });
         await admin.query(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`);
         await admin.query(`DROP OWNED BY ${ROLE}`).catch(() => {});
         await admin.query(`DROP ROLE IF EXISTS ${ROLE}`);
         await admin.query(`CREATE ROLE ${ROLE} LOGIN PASSWORD '${PASSWORD}'`);
         await admin.query(`CREATE SCHEMA ${SCHEMA}`);
         await admin.query(
            `CREATE TABLE ${SCHEMA}.orders AS SELECT g AS id, g AS user_id, 0.1::numeric AS discount FROM generate_series(1, 3) g`,
         );
         await admin.query(
            `CREATE TABLE ${SCHEMA}.users AS SELECT g AS id, (ARRAY['a', 'A'])[g] AS region FROM generate_series(1, 2) g`,
         );
         await admin.query(`GRANT USAGE ON SCHEMA ${SCHEMA} TO ${ROLE}`);
         await admin.query(
            `GRANT SELECT ON ALL TABLES IN SCHEMA ${SCHEMA} TO ${ROLE}`,
         );
         ({ root, db, repo } = await openTempStorage("version-drift-pg-", {
            id: "env-1",
            name: "testEnv",
         }));
         const url = new URL(POSTGRES_URL!);
         url.username = ROLE;
         url.password = PASSWORD;
         env = await Environment.create("testEnv", path.join(root, "env"), [
            {
               name: "warehouse",
               type: "postgres",
               postgresConnection: { connectionString: url.toString() },
            },
         ] as never);
         env.bindVersions(repo, "env-1", {
            downloaderFor: (_p, location) => async (staging) => {
               await fs.promises.cp(location, staging, { recursive: true });
            },
         });
      });

      afterAll(async () => {
         await env?.closeAllConnections().catch(() => {});
         if (root) await disposeTempStorage({ db, root });
      });

      it("a column dropped: refuses the source reading it, and a query reading it through a join; the rest serves", async () => {
         await published();
         await admin.query(`ALTER TABLE ${SCHEMA}.orders DROP COLUMN discount`);
         const pkg = await recheck();
         // A join refuses nothing at load: a query reads through it or not.
         expect(
            pkg.getLoadFindings().map((f) => [f.code, f.location?.sourceName]),
         ).toEqual([["load-compile-failed", "orders"]]);
         expect(await count(pkg, "by_user")).toBe(2);
         await expect(
            joined(pkg, "aggregate: n is o.count()"),
         ).resolves.toBeDefined();
         await expect(joined(pkg, "group_by: o.d")).rejects.toBeInstanceOf(
            RefusedPartError,
         );
         expect(pkg.getLoadFindings()[0].detail?.tableColumn).toBe("discount");
         expect(await count(pkg, "users")).toBe(2);
         await expect(count(pkg, "orders")).rejects.toBeInstanceOf(
            RefusedPartError,
         );
      });

      it("a column renamed: refuses the source reading it, and a query reading it through a join; the rest serves", async () => {
         await published();
         await admin.query(
            `ALTER TABLE ${SCHEMA}.orders RENAME COLUMN discount TO discount_pct`,
         );
         const pkg = await recheck();
         expect(
            pkg.getLoadFindings().map((f) => [f.code, f.location?.sourceName]),
         ).toEqual([["load-compile-failed", "orders"]]);
         await expect(joined(pkg, "group_by: o.d")).rejects.toBeInstanceOf(
            RefusedPartError,
         );
         expect(await count(pkg, "users")).toBe(2);
         // Renamed back, the next reload serves it again.
         await admin.query(
            `ALTER TABLE ${SCHEMA}.orders RENAME COLUMN discount_pct TO discount`,
         );
         const reloaded = await env.getPackage(PKG as never, true);
         expect(reloaded.getLoadFindings()).toEqual([]);
         expect(await count(reloaded, "orders")).toBe(3);
      });

      it("a table dropped: refuses the sources on it, and a query reading it through a join", async () => {
         await published();
         await admin.query(`DROP TABLE ${SCHEMA}.orders`);
         const pkg = await recheck();
         expect(
            pkg.getLoadFindings().map((f) => [f.code, f.location?.sourceName]),
         ).toEqual([["load-table-missing", "orders"]]);
         expect(await count(pkg, "by_user")).toBe(2);
         await expect(
            joined(pkg, "aggregate: n is o.count()"),
         ).rejects.toBeInstanceOf(RefusedPartError);
         expect(pkg.getLoadFindings()[0]).toMatchObject({
            cause: "origin",
            detail: { connection: "warehouse", table: "drift_fixture.orders" },
         });
         expect(await count(pkg, "users")).toBe(2);
      });

      it("a grant revoked: refuses the parts reading that table as load-table-unreadable (cause connection)", async () => {
         await published();
         await admin.query(`REVOKE SELECT ON ${SCHEMA}.orders FROM ${ROLE}`);
         const pkg = await recheck();
         expect(
            pkg
               .getLoadFindings()
               .map((f) => [f.code, f.cause, f.location?.sourceName]),
         ).toEqual([["load-table-unreadable", "connection", "orders"]]);
         await expect(
            joined(pkg, "aggregate: n is o.count()"),
         ).rejects.toBeInstanceOf(RefusedPartError);
         expect(await count(pkg, "users")).toBe(2);
         // Restored, a reload re-checks it and it serves again.
         await admin.query(`GRANT SELECT ON ${SCHEMA}.orders TO ${ROLE}`);
         const reloaded = await env.getPackage(PKG as never, true);
         expect(reloaded.getLoadFindings()).toEqual([]);
         expect(await count(reloaded, "orders")).toBe(3);
      });

      it("a collation changed on a column a gate compares: refuses the gated source and what extends it; an ungated reader serves", async () => {
         const model = [
            "##! experimental.givens",
            "#(secure)",
            "given: REGIONS :: string[]",
            "#(access_filter) region in $REGIONS",
            "source: gated is warehouse.table('drift_fixture.users')",
            "source: gated_more is gated extend {}",
            "source: plain is warehouse.table('drift_fixture.users') extend {",
            "  dimension: r is region",
            "}",
            "",
         ].join("\n");
         await published(model);
         // A nondeterministic collation compares 'a' and 'A' as equal, so
         // the allow-list ['a'] would admit both rows.
         await admin.query(`DROP COLLATION IF EXISTS ${SCHEMA}.ci`);
         await admin.query(
            `CREATE COLLATION ${SCHEMA}.ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`,
         );
         await admin.query(
            `ALTER TABLE ${SCHEMA}.users ALTER COLUMN region TYPE text COLLATE ${SCHEMA}.ci`,
         );
         const pkg = await recheck();
         expect(
            pkg
               .getLoadFindings()
               .map((f) => [f.code, f.location?.sourceName])
               .sort(),
         ).toEqual([
            ["load-dependency-refused", "gated_more"],
            ["load-gate-compare-changed", "gated"],
         ]);
         await expect(
            pkg.getModel("model.malloy")!.runQuery(unrecordedAudit(), {
               query: "run: gated -> { aggregate: c is count() }",
               givens: { REGIONS: ["a"] },
            }),
            // A row filter hides nothing: the refusal answers.
         ).rejects.toBeInstanceOf(RefusedPartError);
         expect(await count(pkg, "plain")).toBe(2);
      });

      it.each([
         [
            "through a dimension",
            [
               "#(access_filter) rg in $REGIONS",
               "source: gated is warehouse.table('drift_fixture.users') extend {",
               "  dimension: rg is region",
               "}",
            ],
         ],
         [
            "through a join",
            [
               "#(access_filter) u.region in $REGIONS",
               "source: gated is warehouse.table('drift_fixture.orders') extend {",
               "  join_one: u is warehouse.table('drift_fixture.users') on user_id = u.id",
               "}",
            ],
         ],
      ])(
         "a collation changed on a column a gate compares %s: refuses the gated source",
         async (_how, gate) => {
            const model = [
               "##! experimental.givens",
               "#(secure)",
               "given: REGIONS :: string[]",
               ...gate,
               "source: plain is warehouse.table('drift_fixture.users')",
               "",
            ].join("\n");
            await published(model);
            await admin.query(`DROP COLLATION IF EXISTS ${SCHEMA}.ci`);
            await admin.query(
               `CREATE COLLATION ${SCHEMA}.ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`,
            );
            await admin.query(
               `ALTER TABLE ${SCHEMA}.users ALTER COLUMN region TYPE text COLLATE ${SCHEMA}.ci`,
            );
            const pkg = await recheck();
            expect(
               pkg
                  .getLoadFindings()
                  .map((f) => [f.code, f.location?.sourceName]),
            ).toEqual([["load-gate-compare-changed", "gated"]]);
            await expect(
               pkg.getModel("model.malloy")!.runQuery(unrecordedAudit(), {
                  query: "run: gated -> { aggregate: c is count() }",
                  givens: { REGIONS: ["a"] },
               }),
               // A row filter hides nothing: the refusal answers.
            ).rejects.toBeInstanceOf(RefusedPartError);
            expect(await count(pkg, "plain")).toBe(2);
         },
      );

      it.each([
         [
            "through a renamed column",
            [
               "#(access_filter) rg in $REGIONS",
               "source: gated is warehouse.table('drift_fixture.users') extend {",
               "  rename: rg is region",
               "}",
            ],
         ],
         [
            "on a source over .sql()",
            [
               "#(access_filter) region in $REGIONS",
               'source: gated is warehouse.sql("SELECT id, region FROM drift_fixture.users")',
            ],
         ],
         [
            "on a source derived from a query",
            [
               "source: base is warehouse.table('drift_fixture.users')",
               "#(access_filter) region in $REGIONS",
               "source: gated is base -> { select: * }",
            ],
         ],
         [
            "through a secure where: beside a gate on another column",
            [
               "#(authorize) 'x' in $REGIONS",
               "source: gated is warehouse.table('drift_fixture.users') extend {",
               "  where: region in $REGIONS",
               "}",
            ],
         ],
      ])(
         "a collation changed on a column a gate compares %s: refuses the gated source",
         async (_how, gate) => {
            const model = [
               "##! experimental.givens",
               "#(secure)",
               "given: REGIONS :: string[]",
               ...gate,
               "source: plain is warehouse.table('drift_fixture.orders')",
               "",
            ].join("\n");
            await published(model);
            await alterRegionCollation();
            const pkg = await recheck();
            expect(
               pkg
                  .getLoadFindings()
                  .filter((f) => f.location?.sourceName === "gated")
                  .map((f) => f.code),
            ).toEqual(["load-gate-compare-changed"]);
            expect(await count(pkg, "plain")).toBe(3);
         },
      );

      it("a collation changed on a column a notebook's gate compares: refuses the notebook", async () => {
         await published(MODEL, {
            "n.malloynb": [
               ">>>malloy",
               "##! experimental.givens",
               "#(secure)",
               "given: REGIONS :: string[]",
               "#(access_filter) region in $REGIONS",
               "source: gated is warehouse.table('drift_fixture.users')",
               ">>>malloy",
               "run: gated -> { aggregate: c is count() }",
               "",
            ].join("\n"),
         });
         await alterRegionCollation();
         const pkg = await recheck();
         expect(
            pkg
               .getLoadFindings()
               .filter((f) => f.location?.file === "n.malloynb")
               .map((f) => [f.scope, f.code]),
         ).toEqual([["model", "load-gate-compare-changed"]]);
      });

      it("credentials made invalid: the parts on that connection are refused as load-connection-unavailable, the version kept degraded", async () => {
         await published();
         await admin.query(
            `ALTER ROLE ${ROLE} PASSWORD 'not-the-one-${PASSWORD}'`,
         );
         const pkg = await recheck();
         const findings = pkg.getLoadFindings();
         expect(findings[0].code).toBe("load-nothing-servable");
         expect(
            findings
               .filter((f) => f.code === "load-connection-unavailable")
               .map((f) => [f.cause, f.location?.sourceName])
               .sort(),
         ).toEqual([
            ["connection", "orders"],
            ["connection", "users"],
         ]);
      });
   },
);
