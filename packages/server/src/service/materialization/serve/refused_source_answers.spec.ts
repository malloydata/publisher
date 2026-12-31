// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What a query on a refused source gets. api-doc.yaml says what decides that:
// whether the plan still holds the table, and otherwise the entry's own
// fallback, but for the few reasons that are answered whatever it is.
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
import { heldRefused, neverPlanned } from "../domain/never_live";
import { settledRefusals } from "../plan/settled_refusals";
import { persistRefusalWarnings } from "../package_warnings";
import { unplannedTableWhy } from "../../inputs/binding_check";

type Reason = components["schemas"]["RefusedSource"]["reason"];

usePackageLoadPool();

/**
 * What a query on a source, view or named query refused for each reason gets when it
 * is declared `refuse`: `held`, 409 until its model changes; `held until planned`, 409
 * until a later plan addresses it; `answered`, as if it were not declared.
 */
const UNDER_REFUSE: Record<Reason, "held" | "held until planned" | "answered"> =
   {
      connection_cannot_hold_table: "answered",
      extract_finding: "answered",
      extract_reader_stored: "answered",
      address_unresolved: "held until planned",
      upstream_unread: "held until planned",
      access_filter: "held",
      authorize: "held",
      bound_invocation_unkeyable: "held",
      build_name_collision: "held",
      column_name_case_collision: "held",
      container_not_found: "held",
      cross_connection_location: "held",
      current_time: "held",
      dot_directory: "held",
      empty_storage: "held",
      env_reference: "held",
      free_parameter: "held",
      generated_build_failed: "held",
      given_where_over_unstored_field: "held",
      hidden_field: "held",
      incremental_unsupported: "held",
      inherited_persist: "held",
      inherited_where_with_given: "held",
      inline_unsupported: "held",
      join_not_in_grain: "held",
      managed_author_sql: "held",
      managed_build_destination_ambiguous: "held",
      materialization_off: "held",
      merge_key_scope_unresolved: "held",
      multi_line_annotation: "held",
      needs_qualified_name: "held",
      nested_result: "held",
      no_stored_columns: "held",
      partial_name_collision: "held",
      reads_given: "held",
      run_target_unsupported: "held",
      stored_join_cycle: "held",
      table_name_collision: "held",
      time_zone: "held",
      unreadable_measure: "held",
      upstream_table_unusable: "held",
   };

describe("each refusal reason, under refuse and under live", () => {
   const { enum: reasons, description } = parse(
      readFileSync(
         resolve(import.meta.dir, "../../../../../../api-doc.yaml"),
         "utf8",
      ),
   ).components.schemas.RefusedSource.properties.reason as {
      enum: Reason[];
      description: string;
   };

   /** The reasons api-doc.yaml lists between `from` and the next full stop. */
   function listed(from: string): Reason[] {
      const text = description.replace(/\s+/g, " ");
      const at = text.indexOf(from);
      expect(at).toBeGreaterThanOrEqual(0);
      const list = text.slice(at + from.length, text.indexOf(". ", at));
      return [...list.matchAll(/`([a-z_]+)`/g)].map(([, r]) => r as Reason);
   }

   const held = (
      reason: Reason,
      fallback: "live" | "refuse",
      origin = "materialize",
   ) =>
      heldRefused({
         tier: "database",
         reason,
         origin,
         freshness: { fallback },
      });

   for (const [reason, answer] of Object.entries(UNDER_REFUSE) as [
      Reason,
      string,
   ][]) {
      it(`${reason} is ${answer} under refuse, and answered under live`, () => {
         for (const origin of ["materialize", "view", "query"]) {
            expect(held(reason, "refuse", origin)).toBe(answer !== "answered");
            expect(held(reason, "live", origin)).toBe(false);
         }
         // One refused before it is planned says its policy with `neverLive` alone.
         expect(heldRefused({ reason, neverLive: true })).toBe(
            answer !== "answered",
         );
         expect(heldRefused({ reason })).toBe(false);
         // A rollup is held for what a later plan can clear, and for nothing else.
         expect(held(reason, "refuse", "rollup")).toBe(
            answer === "held until planned",
         );
         if (answer === "answered") return;
         expect(neverPlanned(reason)).toBe(answer === "held");
         const why = unplannedTableWhy(reason);
         expect(why).toContain(`no build is planned for it (${reason}): `);
         expect(why).toContain("This does not clear by itself.");
      });
   }

   it("are all in the table, and api-doc.yaml names those that differ", () => {
      expect(Object.keys(UNDER_REFUSE).sort()).toEqual([...reasons].sort());
      const those = (...answers: string[]) =>
         reasons.filter((r) => answers.includes(UNDER_REFUSE[r])).sort();
      expect(
         [
            ...listed("Two reasons are answered whatever the fallback"),
            ...listed("Always refused:"),
         ].sort(),
      ).toEqual(those("answered"));
      expect(
         listed(
            "A later plan can clear two with no change to the model:",
         ).sort(),
      ).toEqual(those("held until planned"));
   });

   it("says never live of no source that its connection makes answer live, in its record and in its warning", () => {
      const refused = (reason: Reason) => ({
         name: reason,
         modelPath: "m.malloy",
         tier: "database" as const,
         origin: "materialize" as const,
         reason,
         message: "as its finding says.",
         freshness: { fallback: "refuse" as const },
         neverLive: true as const,
      });
      const plan = settledRefusals(
         {
            refusedSources: {
               a: refused("connection_cannot_hold_table"),
               b: refused("reads_given"),
            },
         } as never,
         {},
      ) as { refusedSources: Record<string, { neverLive?: true }> };
      expect("neverLive" in plan.refusedSources.a).toBe(false);
      expect(plan.refusedSources.b.neverLive).toBe(true);
      expect(
         persistRefusalWarnings(plan as never, {}, {}).map((w) => [
            w.reason,
            w.neverLive,
         ]),
      ).toEqual([
         ["connection_cannot_hold_table", false],
         ["reads_given", true],
      ]);
   });

   it("an extract's own refusal is its binder's, whatever its reason", () => {
      expect(
         heldRefused({
            tier: "extract",
            reason: "reads_given",
            freshness: { fallback: "refuse" },
         }),
      ).toBe(false);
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

   /** A source, a view and a named query whose result reads a given, so that no table can hold it. */
   const neverBuilt = (fallback: string) => {
      const keys = `freshness.window="1h" freshness.fallback="${fallback}"`;
      return `##! experimental { persistence composite_sources givens }
given: role :: string is 'a'
#(materialize) ${keys}
source: g is lake.table('t') extend { where: k = $role } -> { group_by: k }
source: vs is lake.table('t') extend {
  #(materialize) ${keys}
  view: v is { where: k = $role; group_by: k }
}
#(materialize) ${keys}
query: q is lake.table('t') -> { where: k = $role; group_by: k }
source: plain is lake.table('t') extend {}
`;
   };
   const NEVER_BUILT_QUERIES = [
      "run: g -> { group_by: k }",
      "run: vs -> v",
      "run: q",
      // Neither covered by the view, nor declared.
      "run: vs -> { group_by: k }",
      "run: plain -> { group_by: k }",
   ];

   it("is a 409 for a source, a view and a query that can never be built, in a published version and in a package with none", async () => {
      const answers = async (fallback: string, versionId?: string) => {
         const pkg = await load(
            { "m.malloy": neverBuilt(fallback) },
            versionId,
         );
         expect(planned(pkg)).toEqual([]);
         return Promise.all(
            NEVER_BUILT_QUERIES.map((query) =>
               answerOf(pkg, "m.malloy", query),
            ),
         );
      };
      for (const versionId of ["1.0.0", undefined]) {
         expect(await answers("refuse", versionId)).toEqual([
            ["g", "load-table-unbuilt"],
            ["vs", "load-table-unbuilt"],
            // A named query is not called on a source.
            [undefined, "load-table-unbuilt"],
            "live",
            "live",
         ]);
         expect(await answers("live", versionId)).toEqual(
            Array(5).fill("live"),
         );
      }
   });

   it("is announced by the package's warnings and its summary, which say what a query gets", async () => {
      const told = async (fallback: string) => {
         const pkg = await load({ "m.malloy": neverBuilt(fallback) });
         const warnings = (pkg.getPackageMetadata().warnings ?? [])
            .filter((w) => w.code?.endsWith("-not-built"))
            .map((w) => [w.code, w.reason, w.neverLive]);
         const items = (
            pkg.materialization().materializationSummary()?.items ?? []
         ).map(({ state, reason, serves, message, fixes }) => ({
            state,
            reason,
            serves,
            refused: message?.startsWith(
               "Refused (409 SOURCE_REFUSED, load-table-unbuilt): ",
            ),
            live: message?.startsWith(
               "Not built, so queries on it are answered live: ",
            ),
            fixes,
         }));
         return { warnings, items };
      };
      const refuse = await told("refuse");
      expect(refuse.warnings).toEqual([
         ["materialize-not-built", "reads_given", true],
         ["materialize-view-not-built", "reads_given", true],
         ["materialize-query-not-built", "reads_given", true],
      ]);
      expect(refuse.items).toEqual(
         Array(3).fill({
            state: "refused",
            reason: "reads_given",
            serves: "not_judged",
            refused: true,
            live: false,
            fixes: [
               'Remove what the refusal names, or set freshness.fallback="live" if its queries may run on the source\'s own database.',
            ],
         }),
      );
      const live = await told("live");
      expect(live.warnings).toEqual(
         refuse.warnings.map(([code, reason]) => [code, reason, false]),
      );
      expect(live.items).toEqual(
         Array(3).fill({
            state: "refused",
            reason: "reads_given",
            serves: "not_judged",
            refused: false,
            live: true,
            fixes: [
               "Remove what the refusal names, or drop the annotation if the source is not meant to be materialized.",
            ],
         }),
      );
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
               reason: "REFUSED",
               detail:
                  "This table is not built: the package's warnings say why.",
            });
            expect(entry).not.toHaveProperty("tableId");
         }
         expect(compactQueryPath(path!).firstSkip).toEqual({
            reason: "REFUSED",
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
            reason: "REFUSED",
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
