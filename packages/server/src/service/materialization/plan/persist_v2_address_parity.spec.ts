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
import {
   addressesOf,
   planCorpusModel,
} from "../../../test_helpers/corpus_plan";
import {
   closeCorpus,
   type CorpusModel,
   HAMMER_URL,
   hammerModels,
   materializes,
   releasingEach,
} from "../../../test_helpers/persist_corpus";
import { useMaterializationOn } from "../../../test_helpers/settings_env";

const GOLDENS = path.resolve(
   import.meta.dir,
   "../../../../tests/goldens/materialization/corpus",
);

/** An address or compiler key the planner could not compute. */
const UNKEYABLE = "<unkeyable>";

/** One source's recorded addressing. */
interface Recorded {
   address: string;
   key: string;
   modelPath: string | undefined;
}

/** The golden stem of a corpus model, as the corpus goldens name it. */
function stemOf(model: CorpusModel): string {
   const [, scenario, ...rest] = model.label.split("/");
   return path.join(
      "hammer",
      scenario,
      rest.join("__").replace(/\.malloy$/, ""),
   );
}

/**
 * The `persist` sources a golden pair records: each source's address and
 * compiler key from the `.build.sql`, kept when the `.plan.json` says its
 * kind is `persist`; undefined when the model has no goldens or did not
 * compile.
 */
function recordedPersist(stem: string): Map<string, Recorded> | undefined {
   const planFile = path.join(GOLDENS, `${stem}.plan.json`);
   const buildFile = path.join(GOLDENS, `${stem}.build.sql`);
   if (!fs.existsSync(planFile) || !fs.existsSync(buildFile)) return undefined;
   const plan = JSON.parse(fs.readFileSync(planFile, "utf8")) as {
      internal?: {
         kinds?: Record<string, string>;
         sourceModelPaths?: Record<string, string>;
      };
   };
   const kinds = plan.internal?.kinds ?? {};
   const out = new Map<string, Recorded>();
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
            });
         }
         current = {};
      }
   }
   return out;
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
   "hammer/118-an-orchestrator-can-refuse-the-warehouse-recompute/owr__owr daily_regional@<hammer>/owr/owr.malloy",
   "hammer/55-extended-source-inherits-persist/esi__esi daily_with_avg@<hammer>/esi/esi.malloy",
   "hammer/56-extended-source-inherits-persist-database/esc__esc daily_with_avg@<hammer>/esc/esc.malloy",
   "hammer/77-extend-routes-to-the-base-table/erb__erb daily_with_avg@<hammer>/erb/erb.malloy",
   "hammer/86-an-intermediate-reaching-the-warehouse-is-recomputed-and-says-so/cir__cir daily_regional@<hammer>/cir/cir.malloy",
   "hammer/90-an-intermediate-joining-two-stored-sources-is-still-built-from-them/ctp__ctp joined@<hammer>/ctp/ctp.malloy",
   "hammer/91-a-chain-mixing-reused-and-recomputed-sources-builds-in-one-strict-run/cmx__cmx daily_regional@<hammer>/cmx/cmx.malloy",
   "hammer/97-an-ungrouped-aggregate-on-a-lifted-source-serves-from-storage/uag__uag shares@<hammer>/uag/uag.malloy",
];

afterAll(closeCorpus);
useMaterializationOn();

describe("#@ persist address parity over the hammer corpus", () => {
   it(
      "moves no persist source's address, compiler key or model path from the goldens",
      async () => {
         const root = fs.mkdtempSync(path.join(os.tmpdir(), "persist-parity-"));
         const label = (sourceID: string) =>
            sourceID.replace(
               new RegExp(
                  `^(.*@)file://(?:${[root, fs.realpathSync(root)]
                     .map((r) => r.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"))
                     .join("|")})`,
               ),
               "$1<hammer>",
            );
         const moved: string[] = [];
         let compared = 0;
         const dropped: string[] = [];
         try {
            const { models } = await hammerModels(materializes);
            for await (const model of releasingEach(models)) {
               const stem = stemOf(model);
               const recorded = recordedPersist(stem);
               if (!recorded) continue;
               let compiled: Awaited<ReturnType<typeof planCorpusModel>>;
               try {
                  compiled = await planCorpusModel(model, root);
               } catch {
                  if (recorded.size > 0)
                     moved.push(`${stem}: no longer compiles`);
                  continue;
               }
               const planned = new Map<string, Recorded>();
               for (const a of addressesOf(compiled)) {
                  if (compiled.tables[a.sourceID]?.kind !== "persist") continue;
                  // An address or key that cannot be computed is compared
                  // too: it fails against the one the goldens recorded.
                  planned.set(label(a.sourceID), {
                     address: a.address ?? UNKEYABLE,
                     key: a.key ?? UNKEYABLE,
                     modelPath: compiled.tables[a.sourceID]?.modelPath,
                  });
               }
               const retained = new Set(
                  [...planned.values()].map((p) => p.address),
               );
               for (const [sourceID, want] of recorded) {
                  const got = planned.get(sourceID);
                  if (!got) {
                     // Expected only of an inherited-only extension sharing a
                     // retained source's table.
                     if (retained.has(want.address))
                        dropped.push(`${stem} ${sourceID}`);
                     else moved.push(`${stem} ${sourceID}: no longer planned`);
                     continue;
                  }
                  compared++;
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
               }
               // The package's plan holds every model's sources; this
               // model's golden records the ones its own file declares.
               const ownPath = model.entry
                  .slice(HAMMER_URL.length)
                  .split("/")
                  .slice(1)
                  .join("/");
               for (const [sourceID, got] of planned) {
                  if (got.modelPath === ownPath && !recorded.has(sourceID)) {
                     moved.push(`${stem} ${sourceID}: planned, not recorded`);
                  }
               }
            }
         } finally {
            fs.rmSync(root, { recursive: true, force: true });
         }
         // The corpus must be real, or the check passes vacuously.
         expect(compared).toBeGreaterThan(100);
         console.log(
            `persist address parity: ${compared} sources compared, ${dropped.length} inherited-only sources left the plan`,
         );
         expect(moved).toEqual([]);
         // The persist leg plans no extension that only inherits #@ persist
         // (E1): each left the plan at an address a retained source holds,
         // checked above. Pinned, so a change in which sources leave is seen.
         expect(dropped.sort()).toEqual(INHERITED_ONLY_LEFT);
      },
      { timeout: 300000 },
   );
});
