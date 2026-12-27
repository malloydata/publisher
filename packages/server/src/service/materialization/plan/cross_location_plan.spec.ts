// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * P12: a BigQuery build whose reads span two dataset locations fails at the
 * warehouse (no one query reads across locations). The plan reads each
 * dataset a build reads, with the containers a `name=` places tables in, and
 * refuses such a build as `cross_connection_location`, advising an extract
 * of each side into one database. A location it cannot read refuses nothing.
 *
 * Compiled for real, through the plan: BigQuery's dialect from a BigQuery
 * connection whose table schema read answers a fixed schema (nothing reaches
 * BigQuery); the container reader is a stub.
 */

import { BigQueryConnection } from "@malloydata/db-bigquery";
import {
   type Connection,
   FixedConnectionMap,
   MalloyConfig,
} from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import {
   duckdbTestConnections,
   tempBuildPlanPackages,
} from "../../../test_helpers/incremental_test_harness";
import { sourcesIn } from "../../../test_helpers/materialization_test_fixtures";
import { installSettings } from "../../../test_helpers/settings_env";
import {
   readContainersOf,
   readLocationsOf,
   type TargetContainer,
   targetContainerKey,
   type TargetContainerReading,
} from "../domain/target_containers";
import { derivePackagePlan } from "./build_plan";
import type { BuildPlanPackage } from "../domain/plan_input";
import {
   compilePackageBuildPlan,
   computePackageBuildPlan,
} from "./build_plan_compile";

const column = (name: string, type: string) => ({
   name,
   type,
   mode: "NULLABLE",
});

/** The schema each table read answers, by its table's last segment. */
const SCHEMAS: Record<string, ReturnType<typeof column>[]> = {
   orders: [column("cid", "INTEGER"), column("amt", "INTEGER")],
   customers: [column("id", "INTEGER"), column("name", "STRING")],
};

const MODEL = `##! experimental.persistence
source: orders is bq.table('ds_us.orders')
source: customers is bq.table('ds_eu.customers') extend { primary_key: id }

#(materialize) name="out.joined"
source: joined is orders extend {
  join_one: customers with cid
} -> { group_by: customers.name; aggregate: total is amt.sum() }

#(materialize) name="out.solo"
source: solo is orders -> { group_by: cid; aggregate: total is amt.sum() }
`;

const packages = tempBuildPlanPackages();
let restore: () => void;
let schemaSpy: { mockRestore(): void };

beforeAll(() => {
   restore = installSettings({ env: {} }).restore;
   schemaSpy = spyOn(
      BigQueryConnection.prototype as unknown as {
         getTableFieldSchema(path: string): Promise<unknown>;
      },
      "getTableFieldSchema",
   ).mockImplementation(async (path: string) => ({
      schema: { fields: SCHEMAS[path.split(".").pop() ?? ""] },
   }));
});
afterAll(() => {
   schemaSpy.mockRestore();
   restore();
});
afterEach(() => packages.cleanup());

/** The dataset a container names: its last segment. */
const datasetOf = (c: TargetContainer) => c.container.split(".").pop();

/**
 * The compiled plan over `bq`, each container read as `readingOf` answers
 * it, with every container the plan asked for.
 */
async function planWith(
   readingOf: (c: TargetContainer) => TargetContainerReading,
   overrides: Partial<BuildPlanPackage> = {},
) {
   const asked: TargetContainer[] = [];
   const { duckdb } = duckdbTestConnections();
   const connections = new FixedConnectionMap(
      new Map<string, Connection>([
         ["bq", new BigQueryConnection("bq", undefined, { projectId: "p" })],
         ["duckdb", duckdb],
      ]),
      "duckdb",
   );
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(() => connections);
   const pkg = await packages.create(MODEL, {
      getMalloyConfig: () => config,
      readTargetContainers: async (containers: TargetContainer[]) => {
         asked.push(...containers);
         return Object.fromEntries(
            containers.map((c) => [targetContainerKey(c), readingOf(c)]),
         );
      },
      ...overrides,
   });
   return { pkg, plan: await compilePackageBuildPlan(pkg), asked };
}

type Plan = Awaited<ReturnType<typeof planWith>>["plan"];

const names = (plan: Plan) =>
   Object.values(sourcesIn(plan))
      .map((s) => s.name)
      .sort();

const refusals = (plan: Plan) =>
   (plan.annotationFindings ?? []).filter(
      (f) => f.refused?.reason === "cross_connection_location",
   );

/** US for `ds_us`, EU for `ds_eu`, US for a `name=` container. */
const byDataset = (c: TargetContainer): TargetContainerReading =>
   datasetOf(c) === "ds_eu"
      ? { found: true, location: "EU" }
      : { found: true, location: "US" };

describe("P12: a BigQuery build whose reads span two locations", () => {
   it("reads each dataset a build reads, with the name= containers", async () => {
      const { asked } = await planWith(byDataset);
      expect(asked.map(datasetOf).sort()).toEqual(["ds_eu", "ds_us", "out"]);
      expect(asked.every((c) => c.connectionName === "bq")).toBe(true);
   });

   it("is refused at plan, naming both locations and advising an extract", async () => {
      const { plan } = await planWith(byDataset);
      expect(names(plan)).not.toContain("joined");
      expect(names(plan)).toContain("solo");
      const found = refusals(plan);
      expect(found.map((f) => [f.code, f.subject])).toEqual([
         ["materialize-not-built", "joined"],
      ]);
      expect(found[0].message).toContain('location "US"');
      expect(found[0].message).toContain('location "EU"');
      expect(found[0].message).toContain("#(extract) of each side");
      // No stored table is built over an extract, so it never says to.
      expect(found[0].message).toContain("query the extracts");
      expect(found[0].message).not.toContain("build over the extracts");
      // The wire's refusal record says the same.
      const derived = derivePackagePlan(plan, null);
      const wire = Object.values(derived.plan?.refusedSources ?? {}).filter(
         (r) => r.reason === "cross_connection_location",
      );
      expect(wire.map((r) => [r.name, r.tier])).toEqual([
         ["joined", "database"],
      ]);
   });

   it("is planned in a published version, whose load warns", async () => {
      const { pkg, plan, asked } = await planWith(byDataset, {
         getVersionId: () => "1.0.0",
      });
      // A run's own plan leaves the check to the build.
      expect(asked).toEqual([]);
      expect(names(plan)).toEqual(["joined", "solo"]);
      expect(plan.annotationFindings).toEqual([]);

      const loaded = await computePackageBuildPlan(pkg);
      expect(asked.map(datasetOf).sort()).toEqual(["ds_eu", "ds_us", "out"]);
      expect(loaded.plan?.refusedSources ?? {}).toEqual({});
      expect(
         loaded.annotationFindings.map((f) => [f.code, f.subject, f.reason]),
      ).toEqual([
         ["materialize-not-built", "joined", "cross_connection_location"],
      ]);
      expect(loaded.annotationFindings[0].message).toContain(
         "a run that builds it fails",
      );
   });

   it("plans a build whose datasets share a location, whatever its case", async () => {
      const { plan } = await planWith((c) =>
         datasetOf(c) === "ds_eu"
            ? { found: true, location: "us" }
            : { found: true, location: "US" },
      );
      expect(refusals(plan)).toEqual([]);
      expect(names(plan)).toContain("joined");
   });

   it("refuses nothing when a side's location cannot be read (fail open)", async () => {
      for (const unknown of [
         { unread: true },
         { notFound: true },
         { found: true },
      ] as TargetContainerReading[]) {
         const { plan } = await planWith((c) =>
            datasetOf(c) === "ds_eu" ? unknown : byDataset(c),
         );
         expect(refusals(plan)).toEqual([]);
         expect(names(plan)).toContain("joined");
      }
   });
});

describe("the datasets a build reads", () => {
   const reads = [
      { connectionName: "bq", table: "p.ds_us.orders" },
      { connectionName: "bq", table: "`p.ds_eu.customers`" },
      { connectionName: "bq", table: "bare" },
      { connectionName: "other", table: "p.ds_x.t" },
   ];

   it("are its own connection's, by dataset, on BigQuery only", () => {
      expect(
         readContainersOf(
            { connectionName: "bq", dialectName: "standardsql" },
            reads,
         ),
      ).toEqual([
         { connectionName: "bq", container: "p.ds_us" },
         { connectionName: "bq", container: "p.ds_eu" },
      ]);
      expect(
         readContainersOf({ connectionName: "bq", dialectName: "duckdb" }, [
            { connectionName: "bq", table: "a.t" },
         ]),
      ).toEqual([]);
   });

   it("count a dataset in another location than the connection's by its own", () => {
      const containers = [
         { connectionName: "bq", container: "a" },
         { connectionName: "bq", container: "b" },
      ];
      expect(
         readLocationsOf(containers, {
            [targetContainerKey(containers[0])]: {
               found: true,
               location: "US",
            },
            [targetContainerKey(containers[1])]: {
               otherLocation: { location: "EU", expected: "US" },
            },
         }),
      ).toEqual([
         { location: "US", containers: ["a"] },
         { location: "EU", containers: ["b"] },
      ]);
   });
});
