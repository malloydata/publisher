// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Address parity for `#@ persist`: every `persist` table the planner plans
 * over the hammer corpus keeps the content address (`sourceEntityId`, folds
 * included), compiler key and declaring model path the materialization
 * goldens recorded for it. The compiler key is the digest of the address
 * SQL, so an equal key is a byte-identical wire `sql`.
 *
 * The goldens (`tests/goldens/materialization/corpus/hammer/<case>/*.build.sql`
 * and `.plan.json`) record each address under a fixed connection digest, so
 * they keep today's addresses whatever planner produces the plan. A moved
 * address rebuilds a table across every deployment and re-seeds every
 * incremental source on it, so this is a gate, not a characterization.
 *
 * Beside the address, each retained source keeps the facts the goldens
 * record or imply, each compared as a fact of its own: its `annotationFields`
 * (the full chain's `name=`, `refresh=` and incremental keys),
 * its stored tier, its `queryMetadata`, freshness and refresh, its incremental
 * declaration (the keys as written, and the strategy they imply over the
 * recorded columns), and whether its address is folded. Physical table names
 * too: the readable name an auto-run with no prior entry gives each address,
 * against the name v1's plan gave it (the smallest model path, then source,
 * among the sources the goldens record there), and, where v1's namer was an
 * extension that left the plan, the name a run keeps given the manifest entry
 * v1's run recorded under it.
 *
 * One difference is expected of a planner that stops planning an extension
 * that only inherits its base's `#@ persist` (plan-diff class E1): a source
 * the goldens record and the plan no longer holds is accepted only when its
 * recorded address equals that of a source the plan still holds, so no table
 * of its own is dropped. Every other missing or added `persist` source, and
 * every moved address, key or model path, fails.
 */

import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import {
   addressesOf,
   fixedDigest,
   planCorpusModel,
} from "../../../test_helpers/corpus_plan";
import { computeSourceEntityId } from "./addressing";
import {
   closeCorpus,
   type CorpusModel,
   HAMMER_URL,
   hammerModels,
   materializes,
   releasingEach,
} from "../../../test_helpers/persist_corpus";
import { derivePackagePlan } from "./build_plan";
import type { FinishedBuildPlan } from "./build_plan";
import { collectIncrementalDeclarations } from "./build_plan";
import { deriveSelfInstructions } from "../run/run_instructions";
import type { RunPlan } from "../run/run_plan";
import type { ManifestEntry } from "../domain/types";
import {
   narrowestFreshness,
   type DeclaredFreshness,
} from "../domain/freshness";
import { isPersistedQuerySourceID } from "../domain/table_plans";
import {
   namesBefore,
   readableTableName,
   sourceLabel,
} from "../domain/table_name";

const GOLDENS = path.resolve(
   import.meta.dir,
   "../../../../tests/persist_v1_baseline",
);

/** An address or compiler key the planner could not compute. */
const UNKEYABLE = "<unkeyable>";

/** One source's recorded addressing. */
interface Recorded {
   address: string;
   key: string;
   modelPath: string | undefined;
}

/** The wire facts a golden records for one source, beside its address. */
interface RecordedFacts {
   name: string;
   connectionName: string;
   dialect?: string;
   annotationFields: Record<string, string>;
   columns: { name: string; type: string }[];
   queryMetadata: unknown;
   freshness: unknown;
   refresh: unknown;
}

/**
 * A recorded persist source: its addressing, its wire facts, and where v1
 * stored its table (its `storage=` destination as recorded, or `database`).
 */
type RecordedSource = Recorded & {
   facts: RecordedFacts | undefined;
   tier: string;
};

/**
 * The golden stem of a corpus model, as the corpus goldens name it:
 * `/`-separated on every platform, as the pinned lists below spell it.
 */
function stemOf(model: CorpusModel): string {
   const [, scenario, ...rest] = model.label.split("/");
   return ["hammer", scenario, rest.join("__").replace(/\.malloy$/, "")].join(
      "/",
   );
}

/**
 * The `persist` sources a golden pair records: each source's address and
 * compiler key from the `.build.sql`, kept when the `.plan.json` says its
 * kind is `persist`; undefined when the model has no goldens or did not
 * compile.
 */
function recordedPersist(
   stem: string,
): Map<string, RecordedSource> | undefined {
   const planFile = path.join(GOLDENS, `${stem}.plan.json`);
   const buildFile = path.join(GOLDENS, `${stem}.build.sql`);
   if (!fs.existsSync(planFile) || !fs.existsSync(buildFile)) return undefined;
   const plan = JSON.parse(fs.readFileSync(planFile, "utf8")) as {
      internal?: {
         kinds?: Record<string, string>;
         sourceModelPaths?: Record<string, string>;
      };
      wirePlan?: { sources?: Record<string, RecordedFacts> };
   };
   const kinds = plan.internal?.kinds ?? {};
   const facts = (sourceID: string) =>
      withoutStorage(plan.wirePlan?.sources?.[sourceID]);
   const tier = (sourceID: string) =>
      plan.wirePlan?.sources?.[sourceID]?.annotationFields.storage?.trim() ||
      "database";
   const out = new Map<string, RecordedSource>();
   let current: { sourceID?: string; address?: string } = {};
   for (const line of fs.readFileSync(buildFile, "utf8").split("\n")) {
      const sourceID = /^-- sourceID: (.+)$/.exec(line)?.[1];
      if (sourceID) current = { sourceID };
      const address = /^-- sourceEntityId: ([0-9a-f]+)$/.exec(line)?.[1];
      if (address) current.address = address;
      // A source the goldens record as unkeyable has no address or key.
      if (/^-- unkeyable: /.test(line) && current.sourceID) {
         if (kinds[current.sourceID] === "persist") {
            out.set(current.sourceID, {
               address: UNKEYABLE,
               key: UNKEYABLE,
               modelPath: plan.internal?.sourceModelPaths?.[current.sourceID],
               facts: facts(current.sourceID),
               tier: tier(current.sourceID),
            });
         }
         current = {};
      }
      const key = /^-- compiler key: ([0-9a-f]+)/.exec(line)?.[1];
      if (key && current.sourceID && current.address) {
         if (kinds[current.sourceID] === "persist") {
            out.set(current.sourceID, {
               address: current.address,
               key,
               modelPath: plan.internal?.sourceModelPaths?.[current.sourceID],
               facts: facts(current.sourceID),
               tier: tier(current.sourceID),
            });
         }
         current = {};
      }
   }
   return out;
}

/**
 * A source's recorded facts without the destination v1 recorded in
 * `annotationFields`: a corpus model that declared `storage=` when the
 * goldens were recorded and builds in its own warehouse now is compared
 * as the database table it is.
 */
function withoutStorage(
   facts: RecordedFacts | undefined,
): RecordedFacts | undefined {
   if (!facts?.annotationFields.storage) return facts;
   const { storage: _storage, ...annotationFields } = facts.annotationFields;
   return { ...facts, annotationFields };
}

/** What the parity check reads off a package's plan, beside its addresses. */
interface PlannedFacts {
   /** The wire plan's sources, by sourceID. */
   wire: Record<
      string,
      {
         sourceEntityId: string;
         annotationFields?: Record<string, string>;
         queryMetadata?: unknown;
         freshness?: unknown;
         refresh?: unknown;
      }
   >;
   /** The run's view of the plan, which an auto-run names tables from. */
   runPlan: RunPlan;
}

/** {@link PlannedFacts} of a package's finished plan. */
function plannedFacts(compiled: FinishedBuildPlan): PlannedFacts {
   const packagePlan = derivePackagePlan(compiled, null);
   return {
      wire: (packagePlan.plan?.sources ?? {}) as PlannedFacts["wire"],
      runPlan: {
         builds: packagePlan.builds,
         connectionDigests: packagePlan.connectionDigests,
         connectionTypes: packagePlan.connectionTypes,
         managedConnections: packagePlan.managedConnections,
         versionScoped: packagePlan.versionScoped,
         tableFolds: packagePlan.tableFolds,
         upstreamSchemas: packagePlan.upstreamSchemas,
         addresses: packagePlan.addresses,
         asOfBuild: packagePlan.asOfBuild,
         accessReads: packagePlan.accessReads,
         tables: compiled.tables,
         connections: compiled.connections,
      },
   };
}

/**
 * Where the plan stores `sourceID`'s table: `database` when a build on the
 * source's own connection orders it, else `unbuilt`.
 */
function plannedTierOf(runPlan: RunPlan, sourceID: string): string {
   const connection = runPlan.tables[sourceID]?.source.connectionName;
   return runPlan.builds.some(
      (b) => b.connectionName === connection && b.order.includes(sourceID),
   )
      ? "database"
      : "unbuilt";
}

/** `value` as stable text: keys sorted, so objects compare by content. */
function canonical(value: unknown): string {
   return JSON.stringify(value, (_key, v: unknown) =>
      v && typeof v === "object" && !Array.isArray(v)
         ? Object.fromEntries(
              Object.entries(v as Record<string, unknown>).sort(([a], [b]) =>
                 a.localeCompare(b),
              ),
           )
         : v,
   );
}

/**
 * A declaration's incremental facts, as written and as they read over the
 * stored columns: the mode, the watermark and merge keys, the lookback, and
 * the strategy they imply (`range_replace` or `merge`, when the watermark is
 * one of the columns).
 */
function incrementalFactsOf(
   fields: Record<string, string>,
   columns: readonly { name: string }[],
): string {
   const watermark = fields.watermark?.trim();
   const mergeKeys = (fields.merge_key ?? "")
      .split(",")
      .map((k) => k.trim())
      .filter((k) => k !== "");
   const incremental = fields.refresh === "incremental";
   const resolved =
      watermark !== undefined && columns.some((c) => c.name === watermark);
   return canonical({
      refresh: fields.refresh ?? null,
      watermark: watermark ?? null,
      mergeKeys,
      lookback: fields.lookback?.trim() ?? null,
      strategy:
         incremental && resolved
            ? mergeKeys.length > 0
               ? "merge"
               : "range_replace"
            : null,
   });
}

/** The same facts, read off the planner's resolved declaration. */
function plannedIncrementalFacts(
   declaration:
      | ReturnType<typeof collectIncrementalDeclarations>[string]
      | undefined,
): string {
   return canonical({
      refresh: declaration?.refresh ?? null,
      watermark: declaration?.watermark?.name ?? null,
      mergeKeys: (declaration?.mergeKeys ?? []).map((k) => k.name),
      lookback: declaration?.lookback?.text ?? null,
      strategy:
         declaration?.strategy === "merge" ||
         declaration?.strategy === "range_replace"
            ? declaration.strategy
            : null,
   });
}

/**
 * Each retained source's facts that differ from the goldens', one line each:
 * `annotationFields`, tier, `queryMetadata`, freshness, refresh, the
 * incremental declaration, and whether its address is folded (folded under
 * v2 exactly when its recorded address is not its unfolded one).
 */
function factsMoved(
   stem: string,
   sourceID: string,
   want: RecordedSource,
   planned: {
      wire: PlannedFacts["wire"][string] | undefined;
      tier: string;
      incremental: string;
      folded: boolean;
      unfolded: string | undefined;
   },
   /**
    * The recorded freshness of each other source v1 planned at this address
    * (one that left the plan, inherited-only, or one still planned beside
    * it): every wire entry at an address carries the table's one freshness,
    * the narrowest of all.
    * One deliberate difference from v1 (Kyle, option (b)): a source with no
    * fallback votes as no fallback means, stale answers live, so beside a
    * `stale_ok` the expected fallback is `live` where v1 stamped `stale_ok`.
    * `narrowestFreshness` applies it; nothing else departs from v1's.
    */
   sharersAtAddress: readonly unknown[] = [],
): string[] {
   const facts = want.facts;
   // Refused in v1, so out of its wire plan: it must be out of this one too.
   if (!facts) {
      return planned.wire
         ? [`${stem} ${sourceID}: in the wire plan, refused in v1's`]
         : [];
   }
   const wantFolded =
      planned.unfolded !== undefined && planned.unfolded !== want.address;
   const pairs: [string, string, string][] = [
      [
         "annotationFields",
         canonical(facts.annotationFields),
         canonical(planned.wire?.annotationFields ?? {}),
      ],
      ["tier", want.tier, planned.tier],
      [
         "queryMetadata",
         canonical(facts.queryMetadata ?? null),
         canonical(planned.wire?.queryMetadata ?? null),
      ],
      [
         "freshness",
         canonical(
            sharersAtAddress.length === 0
               ? (facts.freshness ?? null)
               : narrowestFreshness([
                    facts.freshness as DeclaredFreshness | null,
                    ...(sharersAtAddress as (DeclaredFreshness | null)[]),
                 ]),
         ),
         canonical(planned.wire?.freshness ?? null),
      ],
      [
         "refresh",
         canonical(facts.refresh ?? null),
         canonical(planned.wire?.refresh ?? null),
      ],
      [
         "incremental",
         incrementalFactsOf(facts.annotationFields, facts.columns),
         planned.incremental,
      ],
      ["folded", String(wantFolded), String(planned.folded)],
   ];
   return pairs
      .filter(([, a, b]) => a !== b)
      .map(([field, a, b]) => `${stem} ${sourceID}: ${field} ${a} -> ${b}`);
}

/** How the parity check names the run's tables. */
const NAMING = { environmentName: "parity", packageName: "pkg" } as const;

/**
 * The table v1's auto-run with no prior entry named a recorded address: an
 * author's `name=` as written, else the readable name of the smallest
 * (model path, source) among the sources the goldens record there.
 */
function v1TableName(sharing: RecordedSource[]): string | undefined {
   const named = sharing.find((s) => s.facts?.annotationFields.name?.trim());
   if (named) return named.facts!.annotationFields.name.trim();
   let namer: { modelPath: string; label: string; s: RecordedSource } | null =
      null;
   for (const s of sharing) {
      if (!s.facts || s.modelPath === undefined) continue;
      const candidate = {
         modelPath: s.modelPath,
         label: sourceLabel(s.facts.name, undefined, {
            persistedQuery: isPersistedQuerySourceID(s.facts.name),
         }),
         s,
      };
      if (!namer || namesBefore(candidate, namer)) namer = candidate;
   }
   if (!namer) return undefined;
   return readableTableName({
      identity: {
         ...NAMING,
         modelPath: namer.modelPath,
         sourceName: namer.s.facts!.name,
      },
      label: namer.label,
      dialect: namer.s.facts!.dialect,
   });
}

/**
 * The table an auto-run names each planned address, by the wire
 * `sourceEntityId`, given `priors` (the manifest entries an earlier run
 * recorded): the instruction's name, or a carried entry's.
 */
function runTableNames(
   facts: PlannedFacts,
   packagePath: string,
   priors: Record<string, ManifestEntry> = {},
): Map<string, string> {
   let derived: ReturnType<typeof deriveSelfInstructions>;
   try {
      derived = deriveSelfInstructions(
         facts.runPlan,
         undefined,
         priors,
         undefined,
         { ...NAMING, packagePath },
      );
   } catch {
      // A run that refuses every source names no table.
      return new Map();
   }
   const out = new Map<string, string>();
   for (const [address, entry] of Object.entries(derived.carried ?? {})) {
      out.set(address, entry.physicalTableName);
   }
   for (const i of derived.instructions) {
      out.set(i.sourceEntityId, i.physicalTableName);
   }
   return out;
}

/**
 * Each physical-name difference of one package against v1, one line each.
 * Every recorded address a retained source holds must take v1's name from a
 * run with no prior entry; where v1 named it after a source that left the
 * plan (E1), a run given v1's recorded entry must keep that name.
 */
function namesMoved(
   label: (sourceID: string) => string,
   recorded: ReadonlyMap<string, RecordedSource>,
   planned: ReadonlyMap<string, Recorded>,
   facts: PlannedFacts,
   packagePath: string,
): { moved: string[]; compared: number; kept: number } {
   const byAddress = new Map<string, RecordedSource[]>();
   for (const [sourceID, r] of recorded) {
      if (r.address === UNKEYABLE || !planned.has(sourceID)) continue;
      byAddress.set(r.address, []);
   }
   for (const r of recorded.values()) byAddress.get(r.address)?.push(r);
   // The wire address of the retained sources at each recorded address.
   const wireAddress = new Map<string, string>();
   const wireSource = new Map<string, string>();
   for (const [sourceID, w] of Object.entries(facts.wire)) {
      const got = planned.get(label(sourceID));
      if (got && byAddress.has(got.address)) {
         wireAddress.set(got.address, w.sourceEntityId);
         wireSource.set(got.address, sourceID);
      }
   }
   const fresh = runTableNames(facts, packagePath);
   const moved: string[] = [];
   let compared = 0;
   const priors: Record<string, ManifestEntry> = {};
   const kept: [string, string][] = [];
   for (const [address, sharing] of byAddress) {
      const want = v1TableName(sharing);
      const wire = wireAddress.get(address);
      if (want === undefined || wire === undefined) continue;
      const got = fresh.get(wire);
      if (got === undefined) continue;
      compared++;
      if (got === want) continue;
      const namerLeft = sharing.some(
         (s) => s.facts && !planned.has(sharingIDOf(recorded, s)),
      );
      if (!namerLeft) {
         moved.push(`${address}: table name ${want} -> ${got}`);
         continue;
      }
      const table = facts.runPlan.tables[wireSource.get(address)!];
      priors[wire] = {
         sourceEntityId: wire,
         physicalTableName: want,
         ...(table ? { connectionName: table.source.connectionName } : {}),
      };
      kept.push([address, want]);
   }
   if (kept.length > 0) {
      const after = runTableNames(facts, packagePath, priors);
      for (const [address, want] of kept) {
         const got = after.get(wireAddress.get(address)!);
         if (got !== want) {
            moved.push(
               `${address}: recorded table name ${want} not kept (${got})`,
            );
         }
      }
   }
   return { moved, compared, kept: kept.length };
}

/** `sourceID`'s address under the fixed digests with no table fold. */
function unfoldedAddressOf(
   compiled: FinishedBuildPlan,
   sourceID: string,
): string | undefined {
   const table = compiled.tables[sourceID];
   if (!table) return undefined;
   try {
      return computeSourceEntityId(
         table.source,
         {
            [table.source.connectionName]: fixedDigest(
               table.source.connectionName,
            ),
         },
         table.target,
         undefined,
         compiled.upstreamSchemas,
      );
   } catch {
      return undefined;
   }
}

/** The sourceID `s` is recorded under in `recorded`. */
function sharingIDOf(
   recorded: ReadonlyMap<string, RecordedSource>,
   s: RecordedSource,
): string {
   for (const [sourceID, r] of recorded) if (r === s) return sourceID;
   return "";
}

/**
 * The corpus's inherited-only extensions (E1), each a `<stem> <sourceID>`
 * the goldens record and the persist leg no longer plans, at the address of
 * a source it still plans.
 */
const INHERITED_ONLY_LEFT: string[] = [
   "hammer/06-a-query-term-over-materialized-sources-still-scopes/qts__qts visible_orders@<hammer>/qts/qts.malloy",
   "hammer/102-a-persisted-extension-builds-its-own-table-under-strict/pex__pex daily_wide@<hammer>/pex/pex.malloy",
   "hammer/105-every-reading-of-a-filtered-parent-applies-its-filter/frp__frp deals_alias@<hammer>/frp/frp.malloy",
   "hammer/105-every-reading-of-a-filtered-parent-applies-its-filter/frp__frp pipeline_now@<hammer>/frp/frp.malloy",
   "hammer/77-extend-routes-to-the-base-table/erb__erb daily_with_avg@<hammer>/erb/erb.malloy",
   "hammer/90-an-intermediate-joining-two-stored-sources-is-still-built-from-them/ctp__ctp joined@<hammer>/ctp/ctp.malloy",
   "hammer/97-an-ungrouped-aggregate-on-a-lifted-source-serves-from-storage/uag__uag shares@<hammer>/uag/uag.malloy",
   "hammer/129-an-own-name-over-an-inherited-persist-keeps-its-own-table/onx__onx a_daily@<hammer>/onx/onx.malloy",
   "hammer/130-query-metadata-alone-claims-no-table/qmo__qmo qm_ext@<hammer>/qmo/qmo.malloy",
   "hammer/56-extended-source-inherits-persist-database/esc__esc daily_with_avg@<hammer>/esc/esc.malloy",
];

/**
 * The corpus's `#(materialize)` extensions of a `#@ persist` base (E2), which
 * v1 planned as persist sources at their base's address and refused
 * `inherited_persist`. They leave the persist leg at the address their base
 * still holds, and the materialize leg plans each as its own table.
 */
const MATERIALIZE_OVER_PERSIST: string[] = [
   "hammer/134-materialize-over-a-persist-base-in-the-warehouse/mpd__base east@<hammer>/mpd/base.malloy",
   "hammer/134-materialize-over-a-persist-base-in-the-warehouse/mpd__top east@<hammer>/mpd/base.malloy",
   "hammer/134-materialize-over-a-persist-base-in-the-warehouse/mpd__top west@<hammer>/mpd/top.malloy",
];

/**
 * The recorded sources whose hammer model no longer declares `storage=`, so
 * v1's record is of another declaration: each moves as the database tier
 * plans it (an address v1 folded its destination into), or under a
 * moved off its warehouse's own source table, which a database table cannot
 * share. Pinned, so a change in what moves is seen.
 */
const CONVERTED_FROM_STORAGE: string[] = [
   'hammer/07-a-join-to-a-materialized-grant-table-serves-per-user/pvj__pvj accounts@<hammer>/pvj/pvj.malloy: annotationFields {"name":"pvj_accounts"} -> {"name":"pvj_accounts_t"}',
   'hammer/07-a-join-to-a-materialized-grant-table-serves-per-user/pvj__pvj grants@<hammer>/pvj/pvj.malloy: annotationFields {"name":"pvj_grants"} -> {"name":"pvj_grants_t"}',
   'hammer/07-a-join-to-a-materialized-grant-table-serves-per-user/pvj__pvj opps@<hammer>/pvj/pvj.malloy: annotationFields {"name":"pvj_opps"} -> {"name":"pvj_opps_t"}',
   "07-a-join-to-a-materialized-grant-table-serves-per-user/pvj fd23eb961ebce416e2efbcfa822d44848635eb2003d7711ddda1abd7d4126195: table name pvj_accounts -> pvj_accounts_t",
   "07-a-join-to-a-materialized-grant-table-serves-per-user/pvj ddb6090be76dc7348a5b30e0548f6ef2e98836a942916176c986d167b8a36055: table name pvj_grants -> pvj_grants_t",
   "07-a-join-to-a-materialized-grant-table-serves-per-user/pvj 74b09e2476274c68e976da42e43118968918ab2bb3316d322c27e043910d4b12: table name pvj_opps -> pvj_opps_t",
   'hammer/01-tenant-scoped-source-serves-per-caller/tsp__tsp orders@<hammer>/tsp/tsp.malloy: annotationFields {"name":"tsp_orders"} -> {"name":"tsp_orders_t"}',
   "01-tenant-scoped-source-serves-per-caller/tsp b70997a611486d9e251b1e3bf78bf04e973b4429213e5933e3a99c2cd7c2ab56: table name tsp_orders -> tsp_orders_t",
   'hammer/81-filter-through-a-materialized-join-still-filters/fmj__fmj regions@<hammer>/fmj/fmj.malloy: annotationFields {"name":"fmj_regions"} -> {"name":"fmj_regions_t"}',
   "81-filter-through-a-materialized-join-still-filters/fmj 41bb2149613988fd939c3f76d037a9ec4589048c3c09a8114c553f10828b2e3e: table name fmj_regions -> fmj_regions_t",
   'hammer/105-every-reading-of-a-filtered-parent-applies-its-filter/frp__frp deals@<hammer>/frp/frp.malloy: annotationFields {"name":"frp_deals"} -> {"name":"frp_deals_t"}',
   "105-every-reading-of-a-filtered-parent-applies-its-filter/frp 9dce68668f4c9afdd11326365c251098976f35118dcac86137845d120b1606eb: recorded table name frp_deals not kept (frp_deals_t)",
   'hammer/15-join-across-two-persisted/jt__jt regions@<hammer>/jt/jt.malloy: annotationFields {"name":"jt_regions"} -> {"name":"jt_regions_t"}',
   'hammer/15-join-across-two-persisted/jt__jt orders@<hammer>/jt/jt.malloy: annotationFields {"name":"jt_orders"} -> {"name":"jt_orders_t"}',
   "15-join-across-two-persisted/jt 9c2f05a717fe2161bbb147f590d625da5de3a7bc7a8b4c0d4e5cffa38b83982f: table name jt_regions -> jt_regions_t",
   "15-join-across-two-persisted/jt 564149a103dc700271633fbe82a9b0b1762021a99d6dfda750206ff461bd12e8: table name jt_orders -> jt_orders_t",
   'hammer/96-an-intermediate-over-an-inline-extend-is-carried/iie__iie regions_kept@<hammer>/iie/iie.malloy: annotationFields {"name":"iie_regions"} -> {"name":"iie_regions_t"}',
   "96-an-intermediate-over-an-inline-extend-is-carried/iie 040a61d03225555b2a8bc5216a1b0bbd245b84185b194929736b1eeb664fd11f: table name iie_regions -> iie_regions_t",
   "hammer/128-a-parameterized-persist-source-plans-with-its-defaults/ppd__ppd by_region_lake@<hammer>/ppd/ppd.malloy: address f6384e21435f4c83f3fb3b47e8ba6c92366627d2b6d796f63c7e670923dff47d -> 22ade7cfc28d62953e008ba3e028be94029151144772f7ad39523dd43e659133",
   "hammer/128-a-parameterized-persist-source-plans-with-its-defaults/ppd__ppd by_region_unbound@<hammer>/ppd/ppd.malloy: address 0732fba106b93e360af4e2fe5bed75360c5fd9cfe5cf63bf5f22af7fee48e3d1 -> 4c27cea745ce115b914bbef87f1989c711a90b6cc709d65a127257d977556c35",
];

afterAll(closeCorpus);

describe("#@ persist address parity over the hammer corpus", () => {
   it(
      "moves no persist source's address, compiler key, model path, facts or table name from the goldens",
      async () => {
         const root = fs.mkdtempSync(path.join(os.tmpdir(), "persist-parity-"));
         // Each root as `pathToFileURL` spells it, the form a sourceID's URL
         // takes on every platform (`file:///D:/…` on Windows).
         const label = (sourceID: string) =>
            sourceID.replace(
               new RegExp(
                  `^(.*@)(?:${[root, fs.realpathSync(root)]
                     .flatMap((r) => [`file://${r}`, pathToFileURL(r).href])
                     .map((r) => r.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"))
                     .join("|")})`,
               ),
               "$1<hammer>",
            );
         const moved: string[] = [];
         let compared = 0;
         let namesCompared = 0;
         // Compared sources v1 stored in a `storage=` destination.
         let storedElsewhere = 0;
         let namesKept = 0;
         const dropped: string[] = [];
         try {
            const { models } = await hammerModels(materializes);
            // Every source the goldens record in each package, which v1's
            // auto-run named its tables from.
            const packageOf = (model: CorpusModel) =>
               `${model.label.split("/")[1]}/${model.entry.slice(HAMMER_URL.length).split("/")[0]}`;
            const recordedInPackage = new Map<
               string,
               Map<string, RecordedSource>
            >();
            for (const model of models) {
               const all = recordedInPackage.get(packageOf(model)) ?? new Map();
               for (const [id, r] of recordedPersist(stemOf(model)) ?? [])
                  all.set(id, r);
               recordedInPackage.set(packageOf(model), all);
            }
            const namesChecked = new Set<string>();
            for await (const model of releasingEach(models)) {
               const stem = stemOf(model);
               // A model with no goldens recorded no persist source (v1 did
               // not compile it, or it has none): any source it now plans in
               // its own file is reported below as planned, not recorded.
               const recorded = recordedPersist(stem) ?? new Map();
               let compiled: Awaited<ReturnType<typeof planCorpusModel>>;
               try {
                  compiled = await planCorpusModel(model, root);
               } catch {
                  if (recorded.size > 0)
                     moved.push(`${stem}: no longer compiles`);
                  continue;
               }
               const facts = plannedFacts(compiled);
               const incremental = collectIncrementalDeclarations(
                  compiled.tables,
               );
               const planned = new Map<string, Recorded>();
               const plannedIDs = new Map<string, string>();
               for (const a of addressesOf(compiled)) {
                  if (compiled.tables[a.sourceID]?.kind !== "persist") continue;
                  // An address or key that cannot be computed is compared
                  // too: it fails against the one the goldens recorded.
                  planned.set(label(a.sourceID), {
                     address: a.address ?? UNKEYABLE,
                     key: a.key ?? UNKEYABLE,
                     modelPath: compiled.tables[a.sourceID]?.modelPath,
                  });
                  plannedIDs.set(label(a.sourceID), a.sourceID);
               }
               const retained = new Set(
                  [...planned.values()].map((p) => p.address),
               );
               // A source the corpus now declares with `#(materialize)` is
               // the materialize leg's, outside this parity.
               const materialized = new Set(
                  Object.entries(compiled.tables)
                     .filter(([, t]) => t?.kind === "materialize")
                     .map(([id]) => label(id)),
               );
               // The table v1 recorded for each moved source, which an
               // inherited-only extension of it shares.
               const movedTables = new Set(
                  [...recorded]
                     .filter(([sourceID]) => materialized.has(sourceID))
                     .map(([, want]) => want.address),
               );
               for (const [sourceID, want] of recorded) {
                  const got = planned.get(sourceID);
                  if (!got) {
                     // Expected only of an inherited-only extension sharing a
                     // retained source's table.
                     if (
                        retained.has(want.address) ||
                        (!materialized.has(sourceID) &&
                           movedTables.has(want.address))
                     )
                        dropped.push(`${stem} ${sourceID}`);
                     else if (!materialized.has(sourceID))
                        moved.push(`${stem} ${sourceID}: no longer planned`);
                     continue;
                  }
                  compared++;
                  if (want.facts && want.tier !== "database") storedElsewhere++;
                  for (const field of [
                     "address",
                     "key",
                     "modelPath",
                  ] as const) {
                     if (got[field] !== want[field]) {
                        moved.push(
                           `${stem} ${sourceID}: ${field} ${want[field]} -> ${got[field]}`,
                        );
                     }
                  }
                  const id = plannedIDs.get(sourceID)!;
                  moved.push(
                     ...factsMoved(
                        stem,
                        sourceID,
                        want,
                        {
                           wire: facts.wire[id],
                           tier: plannedTierOf(facts.runPlan, id),
                           incremental: plannedIncrementalFacts(
                              incremental[id],
                           ),
                           folded: compiled.tableFolds?.[id] !== undefined,
                           unfolded: unfoldedAddressOf(compiled, id),
                        },
                        [...recorded]
                           .filter(
                              ([other, r]) =>
                                 other !== sourceID &&
                                 r.address === want.address,
                           )
                           .map(([, r]) => r.facts?.freshness ?? null),
                     ),
                  );
               }
               // The package's plan holds every model's sources; this
               // model's golden records the ones its own file declares.
               const relative = model.entry.slice(HAMMER_URL.length).split("/");
               const ownPath = relative.slice(1).join("/");
               for (const [sourceID, got] of planned) {
                  if (got.modelPath === ownPath && !recorded.has(sourceID)) {
                     moved.push(`${stem} ${sourceID}: planned, not recorded`);
                  }
               }
               // Physical names, once per package, over every source its
               // goldens record.
               const pkg = packageOf(model);
               if (!namesChecked.has(pkg)) {
                  namesChecked.add(pkg);
                  const names = namesMoved(
                     label,
                     recordedInPackage.get(pkg)!,
                     planned,
                     facts,
                     path.join(root, relative[0]),
                  );
                  namesCompared += names.compared;
                  namesKept += names.kept;
                  moved.push(...names.moved.map((m) => `${pkg} ${m}`));
               }
            }
         } finally {
            fs.rmSync(root, { recursive: true, force: true });
         }
         // The corpus must be real, or the check passes vacuously.
         expect(compared).toBeGreaterThan(100);
         expect(namesCompared).toBeGreaterThan(80);
         console.log(
            `persist address parity: ${compared} sources compared, ${namesCompared} table names (${namesKept} kept from a recorded entry), ${dropped.length} inherited-only sources left the plan`,
         );
         // Every source v1 stored in a destination is now a database table
         // in its own warehouse, and each says so; every other source is
         // still planned on the database tier.
         const toDatabase = /: tier (?!database ->)\S+ -> database$/;
         expect(storedElsewhere).toBeGreaterThan(70);
         expect(moved.filter((m) => toDatabase.test(m)).length).toBe(
            storedElsewhere,
         );
         expect(
            moved.filter((m) => CONVERTED_FROM_STORAGE.includes(m)).sort(),
         ).toEqual([...CONVERTED_FROM_STORAGE].sort());
         expect(
            moved.filter(
               (m) =>
                  !CONVERTED_FROM_STORAGE.includes(m) && !toDatabase.test(m),
            ),
         ).toEqual([]);
         // The persist leg plans no extension that only inherits #@ persist
         // (E1): each left the plan at an address a retained source holds,
         // checked above. Pinned, so a change in which sources leave is seen.
         expect(dropped.sort()).toEqual(
            [...INHERITED_ONLY_LEFT, ...MATERIALIZE_OVER_PERSIST].sort(),
         );
      },
      { timeout: 300000 },
   );
});
