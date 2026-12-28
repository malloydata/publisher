// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `RefusedSource.neverLive` states the declared policy, not what a query on
// the refused source gets. api-doc.yaml says what decides that: whether the
// plan still holds the table, and otherwise what the source reads without it,
// but for the few reasons that refuse with no table in the plan.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { mkdtempSync, readFileSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join, resolve } from "path";
import { parse } from "yaml";
import type { components } from "../../../api";
import { SourceRefusedError } from "../../../errors";
import { compactQueryPath } from "../../../mcp/query_provenance";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../../test_helpers/temp_package";
import { unrecordedAudit } from "../../governance/access_record";
import { packageFromFolder } from "../../../test_helpers/package_from_folder";
import type { Package } from "../../package/package";
import { heldRefused } from "../domain/never_live";

type Reason = components["schemas"]["RefusedSource"]["reason"];

usePackageLoadPool();

describe("the reasons that refuse with no table in the plan", () => {
   const { enum: reasons, description } = parse(
      readFileSync(
         resolve(import.meta.dir, "../../../../../../api-doc.yaml"),
         "utf8",
      ),
   ).components.schemas.RefusedSource.properties.reason as {
      enum: Reason[];
      description: string;
   };

   /** The reasons api-doc.yaml lists after `label`, up to the full stop. */
   function listed(label: string): Reason[] {
      const text = description.replace(/\s+/g, " ");
      const from = text.indexOf(`${label}: `);
      expect(from).toBeGreaterThanOrEqual(0);
      const list = text.slice(from + label.length, text.indexOf(". ", from));
      return [...list.matchAll(/`([a-z_]+)`/g)].map(([, r]) => r as Reason);
   }

   const held = (reason: Reason, fallback: "live" | "refuse") =>
      heldRefused({
         tier: "database",
         reason,
         freshness: { fallback },
      });

   it("are the ones api-doc.yaml lists, and only under refuse", () => {
      expect(
         listed(
            "Refused when this entry's `freshness.fallback` is `refuse`",
         ).sort(),
      ).toEqual(reasons.filter((r) => held(r, "refuse")).sort());
      expect(reasons.filter((r) => held(r, "live"))).toEqual([]);
      // The extract binder's, which refuses an extract's readers itself.
      expect(listed("Always refused")).toEqual(["extract_finding"]);
   });
});

describe("what a query on a refused source gets", () => {
   const cleanups: (() => Promise<void>)[] = [];
   afterAll(async () => {
      for (const cleanup of cleanups) await cleanup();
   });

   async function load(
      files: Record<string, string>,
      versionId?: string,
   ): Promise<Package> {
      const dir = mkdtempSync(join(tmpdir(), "refused-answers-"));
      writePackageFiles(dir, files, { manifest: { name: "shop" } });
      const lake = new DuckDBConnection("lake", join(dir, "lake.duckdb"));
      await lake.runSQL("CREATE TABLE t AS SELECT 'a' AS k");
      const config = new MalloyConfig({ connections: {} });
      config.wrapConnections(() => ({
         lookupConnection: (name?: string) =>
            new FixedConnectionMap(
               new Map([["lake", lake]]),
               "lake",
            ).lookupConnection(name),
      }));
      const pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "shop",
         packagePath: dir,
         connections: config,
         ...(versionId ? { versionId } : {}),
      });
      cleanups.push(async () => {
         await pkg.releaseConnections();
         await lake.close();
         rmSync(dir, { recursive: true, force: true });
      });
      return pkg;
   }

   /** `live`, or the refusal's source and code. */
   async function answerOf(pkg: Package, modelPath: string, query: string) {
      try {
         await pkg.getModel(modelPath)!.runQuery(unrecordedAudit(), { query });
         return "live";
      } catch (error) {
         if (!(error instanceof SourceRefusedError)) throw error;
         return [error.sourceName, error.finding.code];
      }
   }

   const planned = (pkg: Package) =>
      Object.values(pkg.getBuildPlan()?.sources ?? {}).map((s) => s.name);
   const refusals = (pkg: Package) =>
      (pkg.getPackageMetadata().warnings ?? [])
         .filter((w) => w.code?.endsWith("-not-built"))
         .map((w) => [w.reason, w.neverLive]);

   const FLAGS = "##! experimental { persistence composite_sources }\n";
   const stored = (name: string, fallback: string) =>
      `#(materialize) name="${name}" freshness.window="1h" freshness.fallback="${fallback}"
source: s is lake.table('t') -> { group_by: k }
`;

   it("is the fallback's answer while the plan holds the table, in a published version and in a package with none", async () => {
      const answers = async (fallback: string, versionId?: string) => {
         const pkg = await load(
            { "m.malloy": FLAGS + stored("no_such_schema.s", fallback) },
            versionId,
         );
         expect(refusals(pkg)).toEqual([
            ["container_not_found", fallback === "refuse"],
         ]);
         expect(planned(pkg)).toEqual(["s"]);
         return answerOf(pkg, "m.malloy", "run: s -> { group_by: k }");
      };
      for (const versionId of ["1.0.0", undefined]) {
         expect(await answers("refuse", versionId)).toEqual([
            "s",
            "load-table-unbuilt",
         ]);
         expect(await answers("live", versionId)).toBe("live");
      }
   });

   /** A rollup, a stored view and a stored query, none with an address: no query reads the join, whose table has none. */
   const unaddressed = (fallback: string) => {
      const keys = `freshness.window="1h" freshness.fallback="${fallback}"`;
      return `##! experimental { persistence composite_sources virtual_source }
type: ext__t is { k :: string }
source: ext is lake.virtual('nowhere')::ext__t extend { primary_key: k }
source: x is lake.table('t') extend {
  join_one: ext on k = ext.k
  #(rollup) grain=[k] ${keys}
  measure: n is count()
  #(materialize) ${keys}
  view: v is { group_by: k; aggregate: longest is max(length(k)) }
}
source: joined is lake.table('t') extend { join_one: ext on k = ext.k }
#(materialize) ${keys}
query: q is joined -> { group_by: k; aggregate: shortest is min(length(k)) }
`;
   };

   it("is the fallback's answer for a rollup, a view and a query whose address cannot be computed", async () => {
      const answers = async (fallback: string) => {
         const pkg = await load({ "m.malloy": unaddressed(fallback) });
         expect(refusals(pkg)).toEqual(
            Array(3).fill(["address_unresolved", fallback === "refuse"]),
         );
         expect(planned(pkg)).toEqual([]);
         return Promise.all(
            [
               "run: x -> { group_by: k; aggregate: n }",
               "run: x -> v",
               "run: q",
               // Covered by none of the three.
               "run: x -> { aggregate: m is min(k) }",
            ].map((query) => answerOf(pkg, "m.malloy", query)),
         );
      };
      const refused = await answers("refuse");
      expect(refused.map((a) => a[1])).toEqual([
         ...Array(3).fill("load-table-unbuilt"),
         "i",
      ]);
      expect(await answers("live")).toEqual(Array(4).fill("live"));
   });

   it("is named by the path report of the live answer, with no tableId", async () => {
      const pkg = await load({ "m.malloy": unaddressed("live") });
      const named = async (query: string) => {
         const { path } = await pkg
            .getModel("m.malloy")!
            .runQuery(unrecordedAudit(), { query });
         expect(path?.servedBy).toEqual({ kind: "live" });
         const considered = path?.considered ?? [];
         for (const entry of considered) {
            expect(entry).toMatchObject({
               outcome: "skipped",
               reason: "NOT_SERVED",
               code: "refused",
               detail:
                  "This table is not built: the package's warnings say why.",
            });
            expect(entry).not.toHaveProperty("tableId");
         }
         expect(compactQueryPath(path!).firstSkip).toEqual({
            reason: "NOT_SERVED",
            code: "refused",
            message: "This table is not built: the package's warnings say why.",
         });
         return considered.map((c) => [c.kind, c.sourceName]);
      };
      const rollup = ["rollup", "x"];
      expect(await named("run: x -> { group_by: k; aggregate: n }")).toEqual([
         rollup,
      ]);
      expect(await named("run: x -> v")).toEqual([["view", undefined], rollup]);
      expect(await named("run: q")).toEqual([["query", undefined]]);

      const source = await load({
         "m.malloy": `##! experimental { persistence composite_sources virtual_source }
type: ext__t is { k :: string }
source: ext is lake.virtual('nowhere')::ext__t extend { primary_key: k }
#(materialize)
source: s is lake.table('t') extend { join_one: ext on k = ext.k } -> { group_by: k }
source: over is s extend {}
`,
      });
      expect(refusals(source)).toEqual([["address_unresolved", false]]);
      const { path } = await source
         .getModel("m.malloy")!
         .runQuery(unrecordedAudit(), {
            query: "run: over -> { group_by: k }",
         });
      expect(path?.considered).toEqual([
         {
            kind: "materialized",
            origin: "materialize",
            sourceName: "s",
            outcome: "skipped",
            reason: "NOT_SERVED",
            code: "refused",
            detail: "This table is not built: the package's warnings say why.",
         },
      ]);
   });

   it("is its stored base's answer for a rollup the plan does not hold", async () => {
      const answers = async (fallback: string) => {
         const pkg = await load({
            "a.malloy": FLAGS + stored("s", fallback),
            "b.malloy": `${FLAGS}import "a.malloy"\nsource: x is s extend {}\n`,
            "c.malloy": `${FLAGS}import "a.malloy"
import "b.malloy"
source: y is x extend {
  #(rollup) grain=[k]
  measure: n is count()
}
`,
         });
         expect(refusals(pkg)).toEqual([
            ["upstream_table_unusable", fallback === "refuse"],
         ]);
         expect(planned(pkg)).toEqual(["s"]);
         return answerOf(
            pkg,
            "c.malloy",
            "run: y -> { group_by: k; aggregate: n }",
         );
      };
      expect(await answers("refuse")).toEqual(["s", "load-table-unbuilt"]);
      expect(await answers("live")).toBe("live");
   });
});
