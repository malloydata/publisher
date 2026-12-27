// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored table is served only to sources on the connection it was built
 * from. A host may give every connection of a project one fingerprint, which
 * is the connection's digest, so two connections running identical SQL (one
 * Postgres server, a schema per tenant, each reached through its own
 * `search_path`) give their sources one content address. A manifest entry
 * for that address names one connection's table; a source on the other
 * connection must never be answered from it. Each source answers from its
 * own connection, live, whichever side the manifest came from.
 *
 * Needs a real Postgres: set PUBLISHER_TEST_POSTGRES_URL.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { Client } from "pg";
import { withNativeSchema } from "../../test_helpers/host_manifest";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../governance/access_record";
import { Environment } from "../environment/environment";
import { parsePackageName } from "../core/identity";
import { QueryPrivileges } from "./model_query_request";
import type { Package } from "../package/package";
import { heldModel } from "../../test_helpers/spec_environment";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const FINGERPRINT = "one-project-wide-fingerprint";
const TENANTS = ["conn_guard_a", "conn_guard_b"] as const;

/** A connection string reaching the server with `schema` first on its search_path. */
function urlWithSearchPath(schema: string): string {
   const url = new URL(POSTGRES_URL!);
   url.searchParams.set("options", `-c search_path=${schema}`);
   return url.toString();
}

const MODEL = `##! experimental.persistence
source: orders_a is ${TENANTS[0]}.sql("SELECT tenant FROM orders")
source: orders_b is ${TENANTS[1]}.sql("SELECT tenant FROM orders")

#(materialize)
source: summary_a is orders_a -> {
  group_by: tenant
  aggregate: n is count()
}

#(materialize)
source: summary_b is orders_b -> {
  group_by: tenant
  aggregate: n is count()
}

source: joined_a is ${TENANTS[0]}.sql("SELECT 1 AS k") extend {
  join_cross: s is summary_a
}
source: joined_b is ${TENANTS[1]}.sql("SELECT 1 AS k") extend {
  join_cross: s is summary_b
}

#(materialize)
source: only_b is ${TENANTS[1]}.sql("SELECT tenant, 'only' AS tag FROM orders") -> {
  group_by: tenant, tag
  aggregate: n is count()
}
`;

describe.skipIf(!POSTGRES_URL)(
   "a stored table binds only the connection it was built from (Postgres)",
   () => {
      let rootDir: string;
      let env: Environment;
      let pkg: Package;
      let manifest: string;
      let admin: Client;

      /** The tenant's summary, read directly or through a join. */
      async function answer(tenant: "a" | "b", joined = false) {
         const query = joined
            ? `run: joined_${tenant} -> { group_by: tenant is s.tenant, n is s.n }`
            : `run: summary_${tenant} -> { group_by: tenant, n }`;
         const res = await (await heldModel(pkg, "m.malloy"))!.runQuery(
            unrecordedAudit(),
            { query },
            QueryPrivileges.of({ bypassFilters: true }),
         );
         return {
            rows: res.compactResult as unknown as {
               tenant: string;
               n: number;
            }[],
            servedBy: res.path?.servedBy.kind ?? "live",
         };
      }

      beforeAll(async () => {
         admin = new Client({ connectionString: POSTGRES_URL });
         await admin.connect();
         for (const [i, schema] of TENANTS.entries()) {
            await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
            await admin.query(`CREATE SCHEMA ${schema}`);
            // Each tenant's own rows, and a different count, so an answer
            // read from the other tenant's table is told apart.
            await admin.query(
               `CREATE TABLE ${schema}.orders AS SELECT '${schema}'::text AS tenant FROM generate_series(1, ${i + 2})`,
            );
            // What a build of this tenant's summary wrote, in its own schema.
            await admin.query(
               `CREATE TABLE ${schema}.summary_built AS SELECT '${schema}'::text AS tenant, ${i + 2}::bigint AS n`,
            );
            await admin.query(
               `CREATE TABLE ${schema}.only_built AS SELECT '${schema}'::text AS tenant, 'only'::text AS tag, ${i + 2}::bigint AS n`,
            );
         }
         rootDir = await fs.mkdtemp(
            path.join(os.tmpdir(), "publisher-conn-guard-"),
         );
         const envPath = path.join(rootDir, "env");
         manifest = path.join(rootDir, "manifest.json");
         writePackageFiles(
            path.join(envPath, "pkg"),
            { "m.malloy": MODEL },
            { manifest: { name: "pkg", manifestLocation: manifest } },
         );
         env = await Environment.create(
            "testEnv",
            envPath,
            TENANTS.map((name) => ({
               name,
               type: "postgres",
               fingerprint: FINGERPRINT,
               postgresConnection: {
                  connectionString: urlWithSearchPath(name),
               },
            })) as never,
         );
         await env.addPackage("pkg");
         pkg = await env.getPackage(parsePackageName("pkg"), false);
      });

      afterAll(async () => {
         await env?.closeAllConnections().catch(() => {});
         for (const schema of TENANTS) {
            await admin
               ?.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`)
               .catch(() => {});
         }
         await admin?.end().catch(() => {});
         await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
      });

      /** The host names `manifest`, as it is now. */
      async function bound(): Promise<void> {
         await env.updatePackage("pkg", {
            name: "pkg",
            manifestLocation: manifest,
         });
         pkg = env.peekPackage("pkg")!;
      }

      /** The addresses that the two tenants' summaries would have, were they planned. */
      async function ownAddresses(): Promise<string[]> {
         return Promise.all(
            ["a", "b"].map(async (tenant) => {
               const only = `only_${tenant}`;
               writePackageFiles(
                  path.join(rootDir, "env", only),
                  {
                     "m.malloy": MODEL.replace(
                        new RegExp(
                           `#\\(materialize\\)\nsource: summary_${tenant === "a" ? "b" : "a"} `,
                        ),
                        (found) => found.replace("#(materialize)\n", ""),
                     ),
                  },
                  { manifest: { name: only } },
               );
               await env.addPackage(only);
               const alone = await env.getPackage(
                  parsePackageName(only),
                  false,
               );
               return Object.values(alone.getBuildPlan()!.sources).find(
                  (s) => s.name === `summary_${tenant}`,
               )!.sourceEntityId;
            }),
         );
      }

      it("withholds the address the two tenants' sources share: neither is planned, built or served", () => {
         const plan = pkg.getBuildPlan();
         expect(
            (plan?.omittedSources ?? []).map((o) => o.sourceID.split("@")[0]),
         ).toEqual(["summary_a", "summary_b"]);
         // A source no other connection shares an address with is planned.
         expect(Object.values(plan?.sources ?? {}).map((s) => s.name)).toEqual([
            "only_b",
         ]);
      });

      for (const [i, builtOn] of TENANTS.entries())
         for (const named of [true, false])
            it(`answers each tenant from its own data with a manifest built on ${builtOn}${named ? "" : " that names no connection"}`, async () => {
               const addresses = await ownAddresses();
               await fs.writeFile(
                  manifest,
                  JSON.stringify({
                     builtAt: new Date().toISOString(),
                     strict: false,
                     entries: Object.fromEntries(
                        addresses.map((address) => [
                           address,
                           withNativeSchema(
                              {
                                 sourceEntityId: address,
                                 sourceName: `summary_${i === 0 ? "a" : "b"}`,
                                 physicalTableName: `${builtOn}.summary_built`,
                                 ...(named ? { connectionName: builtOn } : {}),
                              },
                              [
                                 { name: "tenant", type: "text" },
                                 { name: "n", type: "bigint" },
                              ],
                           ),
                        ]),
                     ),
                  }),
               );
               await bound();
               for (const joined of [false, true]) {
                  const a = await answer("a", joined);
                  const b = await answer("b", joined);
                  // Never the other tenant's rows.
                  expect(a.rows).toEqual([{ tenant: TENANTS[0], n: 2 }]);
                  expect(b.rows).toEqual([{ tenant: TENANTS[1], n: 3 }]);
                  // An address two connections share binds neither: both live.
                  expect([a.servedBy, b.servedBy]).toEqual(["live", "live"]);
               }
            });

      for (const [builtOn, named] of [
         [TENANTS[0], true],
         [TENANTS[1], true],
         // Naming no connection: the address alone cannot say which built it,
         // since the two connections share one digest.
         [TENANTS[0], false],
         [TENANTS[1], false],
      ] as const)
         it(`binds ${TENANTS[1]}'s own table only from an entry built on ${TENANTS[1]} (built on ${builtOn}${named ? "" : ", naming no connection"})`, async () => {
            const only = Object.values(pkg.getBuildPlan()!.sources).find(
               (s) => s.name === "only_b",
            )!;
            await fs.writeFile(
               manifest,
               JSON.stringify({
                  builtAt: new Date().toISOString(),
                  strict: false,
                  entries: {
                     [only.sourceEntityId]: withNativeSchema(
                        {
                           sourceEntityId: only.sourceEntityId,
                           sourceName: "only_b",
                           physicalTableName: `${builtOn}.only_built`,
                           ...(named ? { connectionName: builtOn } : {}),
                        },
                        [
                           { name: "tenant", type: "text" },
                           { name: "tag", type: "text" },
                           { name: "n", type: "bigint" },
                        ],
                     ),
                  },
               }),
            );
            await bound();
            // What every compile and leg of the package is handed.
            const handed = Object.keys(
               pkg.materialization().binding.getBuildManifestEntries() ?? {},
            );
            const res = await (await heldModel(pkg, "m.malloy"))!.runQuery(
               unrecordedAudit(),
               { query: "run: only_b -> { group_by: tenant, n }" },
               QueryPrivileges.of({ bypassFilters: true }),
            );
            // Never the other connection's rows.
            expect(res.compactResult as unknown).toEqual([
               { tenant: TENANTS[1], n: 3 },
            ]);
            if (builtOn === TENANTS[1] && named) {
               expect(handed).toContain(only.sourceEntityId);
               expect(res.path?.servedBy.kind).toBe("materialized");
            } else {
               expect(handed).toEqual([]);
               expect(res.path?.servedBy.kind ?? "live").toBe("live");
            }
         });
   },
);
