// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A build stores what DuckDB 1.5 did: the typed value of a CSV column's cast,
 * and SQL's old answers (config.ts, DUCKDB_1_5_SQL_OPTIONS). In a DuckDB file,
 * in a package's own DuckDB and in a DuckLake, and an extract into a DuckLake.
 * A wrong value would stay stored. The package loads in a load worker.
 */

import { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { recordConnectionType } from "../../src/service/connections/connection_type";
import { parsePackageName } from "../../src/service/core/identity";
import { Environment } from "../../src/service/environment/environment";
import { describeExtractColumns } from "../../src/service/extracts/describe_extract";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import type { PlannedExtract } from "../../src/service/materialization/domain/extract_generation";
import { checkExtractInstructions } from "../../src/service/materialization/domain/extract_instructions";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type { ResourceRepository } from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { buildExtracts } from "../../src/test_helpers/extract_builds";
import { fileLake } from "../../src/test_helpers/extract_lake";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import { heldModel } from "../../src/test_helpers/spec_environment";

const CSV =
   "id,d,ts,n\n1,2024/01/02,2024-01-02 03:04:05,.5\n2,2024/01/03,2024-01-03 03:04:05,1.50\n";
const CASTS = `SELECT id, d::VARCHAR AS d_text, ts::DATE AS ts_day, n::VARCHAR AS n_text, n::BIGINT AS n_int`;
/** What DuckDB 1.5 stored. */
const STORED = [
   { id: "1", d_text: "2024-01-02", ts_day: "2024-01-02", n_text: "0.5" },
   { id: "2", d_text: "2024-01-03", ts_day: "2024-01-03", n_text: "1.5" },
];
/** SQL whose answer DuckDB 2.0 changes: `~`, a division by zero, and an arrow lambda. */
const OLD_SQL =
   "SELECT id, org, id % 0 AS r, list_transform([id], x -> x + 1)[1] AS l FROM (VALUES (1, 'acme'), (2, 'acme-eu')) t(id, org)";
const OLD_SQL_STORED = [
   { id: "1", org: "acme", whole: true, r: null, l: "2" },
   { id: "2", org: "acme-eu", whole: false, r: null, l: "3" },
];
const READ = `SELECT id::VARCHAR AS id, d_text, ts_day::VARCHAR AS ts_day, n_text`;

const posix = (p: string): string => p.replace(/\\/g, "/");

describe("a stored table built over a CSV", () => {
   const ENV = "e1";
   const PKG = "pkg";
   let root: string;
   let envPath: string;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment | undefined;
   let restore: () => void;

   beforeEach(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await freshLoadPool();
      ({ root, envPath, db, repo } = await openTempStorage("csv-stored-", {
         id: "env-1",
         name: ENV,
      }));
      fs.mkdirSync(path.join(envPath, "lake", "data"), { recursive: true });
      fs.writeFileSync(path.join(envPath, "t.csv"), CSV);
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      env = undefined;
      await disposeTempStorage({ db, root });
      restore();
      await freshLoadPool();
   });

   const lake = () => posix(path.join(envPath, "lake"));
   const destinations: Record<string, () => string | undefined> = {
      "a DuckDB file": () => "SELECT 1",
      "a DuckLake": () =>
         [
            "LOAD ducklake",
            `ATTACH IF NOT EXISTS 'ducklake:${lake()}/c.ducklake' AS origin_lake (DATA_PATH '${lake()}/data/')`,
            "USE origin_lake",
         ].join(";\n"),
      "a package's own DuckDB": () => undefined,
   };
   for (const [destination, setup] of Object.entries(destinations)) {
      it.skipIf(process.platform === "win32")(
         `holds the casts' typed values: ${destination}`,
         async () => {
            const setupSQL = setup();
            const connection = setupSQL ? "warehouse" : "duckdb";
            const file = setupSQL
               ? posix(path.join(envPath, "t.csv"))
               : "data/t.csv";
            writePackageFiles(
               path.join(envPath, PKG),
               {
                  "data/t.csv": CSV,
                  "m.malloy": `##! experimental { persistence sql_functions givens }
source: raw is ${connection}.table('${file}') extend {
   dimension: d_text is d::string
   dimension: ts_day is ts::date
   dimension: n_text is n::string
}

#(materialize) name="stored_casts"
source: casts is raw -> { select: id, d_text, ts_day, n_text }

#(materialize) name="stored_later"
source: later is casts -> { where: d_text != '2024-01-02'; select: id }

given: TEAM :: string
given: ROLE :: string is sql_string("CASE WHEN 'acme-eu' ~ 'acme' THEN 'analyst' ELSE 'none' END")

source: orgs is ${connection}.sql("""${OLD_SQL}""") extend {
   dimension: whole is sql_boolean("\${org} ~ 'acme'")
   dimension: team is sql_string("CASE WHEN \${org} ~ 'acme' THEN 'acme' ELSE 'other' END")
}

#(materialize) name="stored_old_sql"
source: old_sql is orgs -> { select: id, org, whole, r, l }

#(access_filter) team = $TEAM
source: by_team is orgs extend {}

source: by_default is orgs extend { where: $ROLE = 'analyst' }
`,
               },
               { manifest: { name: PKG, description: "fixture" } },
            );
            env = await Environment.create(
               ENV,
               envPath,
               setupSQL
                  ? [
                       {
                          name: connection,
                          type: "duckdb",
                          duckdbConnection: { setupSQL },
                       } as never,
                    ]
                  : [],
            );
            await env.addPackage(PKG);
            const service = serviceOverEnvironment(
               () => repo,
               () => env!,
            );
            const { id } = await service.createMaterialization(ENV, PKG, {});
            const settled = async () => {
               const deadline = Date.now() + 60_000;
               for (;;) {
                  const m = await repo.getMaterializationById(id);
                  if (
                     m &&
                     ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
                        m.status,
                     )
                  ) {
                     return m;
                  }
                  if (Date.now() > deadline) throw new Error("never settled");
                  await new Promise((resolve) => setTimeout(resolve, 20));
               }
            };
            const run = await settled();
            expect([run.status, run.error]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
            const pkg = await env.getPackage(parsePackageName(PKG), false);
            const ask = async (
               query: string,
               givens?: Record<string, string>,
            ) => {
               const answer = await (await heldModel(
                  pkg,
                  "m.malloy",
               ))!.runQuery(
                  unrecordedAudit(),
                  { query, givens } as never,
                  QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
               );
               return {
                  from: answer.servedFrom,
                  rows: answer.compactResult as unknown as Record<
                     string,
                     unknown
                  >[],
               };
            };
            const casts = await ask(
               "run: casts -> { select: id, d_text, ts_day, n_text; order_by: id }",
            );
            expect(casts.from).toBe("database");
            expect(
               casts.rows.map((row) => ({
                  ...row,
                  id: String(row.id),
                  ts_day: new Date(row.ts_day as string)
                     .toISOString()
                     .slice(0, 10),
               })),
            ).toEqual(STORED);
            const old = await ask(
               "run: old_sql -> { select: *; order_by: id }",
            );
            expect(old.from).toBe("database");
            expect(
               old.rows.map((row) => ({
                  ...row,
                  id: String(row.id),
                  l: String(row.l),
               })),
            ).toEqual(OLD_SQL_STORED);
            // Live, over a column that uses `~`.
            const byTeam = await ask("run: by_team -> { select: org }", {
               TEAM: "acme",
            });
            expect(byTeam.from).toBeNull();
            expect(byTeam.rows).toEqual([{ org: "acme" }]);
            // A given's default that uses it: 'none', so no row.
            const byDefault = await ask("run: by_default -> { select: org }");
            expect(byDefault.rows).toEqual([]);
            const later = await ask("run: later -> { select: id }");
            expect(later.from).toBe("database");
            expect(later.rows.map((row) => String(row.id))).toEqual(["2"]);
         },
         120_000,
      );
   }
});

describe("an extract over a CSV into a DuckLake", () => {
   it("holds the casts' typed values", async () => {
      const lake = await fileLake();
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "csv-extract-"));
      const csv = posix(path.join(dir, "t.csv"));
      fs.writeFileSync(csv, CSV);
      const duck = recordConnectionType(
         new MalloyDuckDBConnection("duck", path.join(dir, "origin.duckdb")),
         "duckdb",
      );
      try {
         const address = "casts__x0123456789abcdef";
         const planned: PlannedExtract = {
            sourceEntityId: address,
            sourceID: "casts@a.malloy",
            target: "credible.casts",
            connection: "credible",
            table: "casts",
            address,
            queryName: "casts",
            modelPath: "a.malloy",
            line: 0,
            destination: { name: "lake", schema: "main" },
            originConnection: "duck",
            originDialect: "duckdb",
            sql: `${CASTS}, d::VARCHAR ~ '2024' AS part, id % 0 AS r, list_transform([id], x -> x + 1)[1] AS l FROM '${csv}'`,
            columns: [
               { name: "id", type: "number" },
               { name: "d_text", type: "string" },
               { name: "ts_day", type: "date" },
               { name: "n_text", type: "string" },
               { name: "n_int", type: "number" },
               { name: "part", type: "boolean" },
               { name: "r", type: "number" },
               { name: "l", type: "number" },
            ],
            upstreams: [],
            upstreamAddresses: {},
            exactCompare: [],
         };
         const checked = checkExtractInstructions(
            [
               {
                  sourceEntityId: address,
                  materializedTableId: "m-1",
                  physicalTableName: `${address}__g1`,
                  destination: "lake",
                  generation: 1,
                  extract: {},
               },
            ],
            [planned],
         );
         expect(checked.problems).toEqual([]);
         const built = await buildExtracts(checked.extracts, {
            owner: "e1/pkg",
            environment: {
               getApiConnection: () =>
                  ({ name: "duck", type: "duckdb" }) as never,
               getStorageDestination: () => lake.destination,
               getEnvironmentPath: () => lake.environmentPath,
            },
            managedSchemas: async () => new Set(["main"]),
            originConnection: async () => duck,
            describeOrigin: (connection, sql, options) =>
               describeExtractColumns(
                  connection,
                  { sql, columns: [] },
                  options,
               ),
         });
         expect(built.failures).toEqual({});
         expect(
            await lake.query(
               `${READ}, n_int::VARCHAR AS n_int, part, r, l::VARCHAR AS l FROM lake.main."${address}__g1" ORDER BY 1`,
            ),
         ).toEqual([
            { ...STORED[0], n_int: "0", part: false, r: null, l: "2" },
            { ...STORED[1], n_int: "2", part: false, r: null, l: "3" },
         ]);
      } finally {
         lake.restore();
         await duck.close();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   }, 120_000);
});
