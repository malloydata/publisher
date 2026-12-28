// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package with a stored source, a rollup and a file that imports them, over tables
 * that are there at every start, and the manifests that a host names for it. Each row
 * of a stored table says which manifest it is from, so an answer tells what is bound.
 */

import * as fs from "fs";
import * as path from "path";
import { withNativeSchema } from "../../src/test_helpers/host_manifest";

/** The builds: each has the same tables under names of its own. */
export const BUILDS = ["one", "two"] as const;
export type Build = (typeof BUILDS)[number];

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend {
  #(rollup) grain=["status"]
  measure: order_count is count()
  view: by_status is { group_by: status; aggregate: order_count; order_by: status }
}

#(materialize)
source: kept is orders -> { group_by: weekday; aggregate: n is order_count }
`,
   "reports.malloy": `import "orders.malloy"
source: early is kept extend { where: weekday < 3 }
`,
};

/** `kept` over seven weekdays, live. In a build each count is a number of its own. */
const LIVE_N = 100;
const N: Record<Build, number> = { one: 1, two: 2 };

const SETUP = [
   "CREATE TABLE IF NOT EXISTS orders AS SELECT i AS id, i % 7 AS weekday, 'status ' || (i % 3) AS status FROM range(700) t(i)",
   ...BUILDS.map(
      (build) =>
         `CREATE TABLE IF NOT EXISTS kept_${build} AS SELECT i AS weekday, ${N[build]}::BIGINT AS n FROM range(7) t(i)`,
   ),
].join("; ");

/** The variables that a server of {@link storedConnection} is started with. */
export const STORED_ENV = { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" };

export const storedConnection = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: { setupSQL: `${SETUP};` },
};

/** Writes the package under `dir`, as the version `version`, and returns where it is. */
export function writeStoredPackage(
   dir: string,
   name: string,
   version = "1.0.0",
): string {
   const at = path.join(dir, `${name}-${version}`);
   fs.mkdirSync(at, { recursive: true });
   for (const [file, text] of Object.entries({
      ...FILES,
      "publisher.json": JSON.stringify({
         name,
         version,
         // Each version builds, and binds, tables of its own.
         materialization: { scope: "version" },
      }),
   }))
      fs.writeFileSync(path.join(at, file), text);
   return at;
}

/** What {@link StoredVersion.answersFrom} asks. */
const ASKED = [
   { model: "orders.malloy", query: "run: kept -> { group_by: n }" },
   { model: "reports.malloy", query: "run: early -> { group_by: n }" },
];
export const STORED_QUERIES = ASKED.map(({ query }) => query);

/** The routes of one version of a stored package. */
export class StoredVersion {
   constructor(
      private readonly baseUrl: () => string,
      private readonly environment: string,
      private readonly name: string,
      private readonly version = "1.0.0",
   ) {}

   async call(
      method: string,
      route: string,
      body?: unknown,
   ): Promise<{ status: number; body: Record<string, unknown> }> {
      const res = await fetch(
         `${this.baseUrl()}/api/v0/environments/${this.environment}/packages${route}`,
         {
            method,
            ...(body !== undefined && {
               headers: { "content-type": "application/json" },
               body: JSON.stringify(body),
            }),
         },
      );
      const text = await res.text();
      return { status: res.status, body: text ? JSON.parse(text) : {} };
   }

   publish(location: string) {
      return this.call("POST", "", { name: this.name, location });
   }

   get() {
      return this.call("GET", `/${this.name}/versions/${this.version}`);
   }

   /** Has its inputs checked, as a first query would. */
   check() {
      return this.call(
         "POST",
         `/${this.name}/versions/${this.version}/checks`,
         { mode: "refused" },
      );
   }

   /** Writes the manifest of `build` under `dir`, and returns where it is. */
   async manifestOf(build: Build, dir: string): Promise<string> {
      const plan = await this.call(
         "GET",
         `/${this.name}/build-plan?versionId=${this.version}`,
      );
      const sources = Object.values(
         (plan.body.sources ?? {}) as Record<
            string,
            { name?: string; sourceEntityId?: string }
         >,
      );
      const id = sources.find(({ name }) => name === "kept")?.sourceEntityId;
      if (!id) throw new Error(`no address: ${JSON.stringify(plan)}`);
      const file = path.join(dir, `${this.name}-${build}.json`);
      fs.writeFileSync(
         file,
         JSON.stringify({
            strict: false,
            entries: {
               [id]: withNativeSchema(
                  {
                     sourceEntityId: id,
                     sourceName: "kept",
                     physicalTableName: `kept_${build}`,
                     connectionName: "warehouse",
                  },
                  [
                     { name: "weekday", type: "BIGINT" },
                     { name: "n", type: "BIGINT" },
                  ],
               ),
            },
         }),
      );
      return file;
   }

   bind(manifestLocation: string | null) {
      return this.call(
         "PUT",
         `/${this.name}/versions/${this.version}/manifest`,
         { manifestLocation },
      );
   }

   /** What the stored source answers from, by its file and by the one that imports it. */
   async answersFrom(): Promise<Build | "live" | string> {
      const from = new Set<string>();
      for (const { model, query } of ASKED) {
         const { status, body } = await this.call(
            "POST",
            `/${this.name}/models/${model}/query`,
            { query, versionId: this.version, compactJson: true },
         );
         if (status !== 200) {
            from.add(`${status} ${JSON.stringify(body)}`);
            continue;
         }
         const rows = JSON.parse(body.result as string) as { n: number }[];
         const n = Number(rows[0]?.n);
         const build = BUILDS.find((one) => N[one] === n);
         const servedFrom = build ? "database" : null;
         from.add(
            rows.length === 1 &&
               (body.servedFrom ?? null) === servedFrom &&
               (build || n === LIVE_N)
               ? (build ?? "live")
               : JSON.stringify(body),
         );
      }
      return [...from].join(" and ");
   }
}
