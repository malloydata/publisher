// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Materialization characterization goldens over the repo's persist corpus
 * (phase 5, step 1): every hammer scenario model that materializes, through
 * v1 `#@ persist` or v2 `#(materialize)` /
 * `#(rollup)` (`test_helpers/persist_corpus.ts`), compiled against its
 * DuckDB stand-in and planned through `collectModelBuildPlan` with the
 * materialize switch on, as a package load plans each model. The persist fixtures are packages,
 * and run through the package goldens instead.
 *
 * Per model, under `corpus/hammer/<scenario>/`:
 *
 *  - `.plan.json`: the wire build plan this model alone derives (SQL as
 *    fingerprints), the internal `MaterializePlan`s and rollup plans, gate
 *    outcomes and findings; or the compile error, for a model the stand-in
 *    cannot compile;
 *  - `.build.sql`: each planned source's address, compiler key, address and
 *    build SQL, in build order, then every generated build file.
 *
 * No query runs: the hammer suite, on Postgres, owns the serving side.
 *
 * To regenerate after an intended change (from `packages/server`):
 *
 *    UPDATE_GOLDENS=1 bun test --timeout 200000 tests/component/materialization_goldens
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   derivePackagePlan,
   type FinishedBuildPlan,
} from "../../../src/service/materialization/plan/build_plan";
import { COMPILE_ROOT } from "../../../src/service/core/compile_root";
import { planCorpusModel } from "../../../src/test_helpers/corpus_plan";
import {
   closeCorpus,
   type CorpusModel,
   hammerModels,
   materializes,
   releasingEach,
} from "../../../src/test_helpers/persist_corpus";
import {
   addressesOf,
   GeneratedFiles,
   internalPlans,
   learnAddresses,
   renderBuild,
   sqlFingerprint,
} from "./capture";
import {
   expectGolden,
   removeGoldens,
   unclaimedGoldens,
   UPDATING,
} from "./golden_files";
import { Normalizer } from "./normalize";

/** A compile error's first diagnostic line (`line 3: …`), if it has one. */
function firstDiagnostic(message: string): string | undefined {
   return message.split("\n").find((l) => /^line \d+:/.test(l));
}

interface Planned {
   plan: string;
   build: string | undefined;
}

/**
 * Plan one corpus model as a package load plans a model, under `root`
 * (`planCorpusModel`), and render its goldens.
 */
async function planModel(model: CorpusModel, root: string): Promise<Planned> {
   // The package compiles in the fixed folder: named as its own here.
   const packageName = model.label.split("/")[2];
   const normalizer = new Normalizer()
      .addRoot(root, "<hammer>")
      .addRoot(COMPILE_ROOT, `<hammer>/${packageName}`)
      // The normalizer writes a Windows `\` as `/` only right after `<hammer>`.
      .addReplacement(COMPILE_ROOT + path.sep, `<hammer>/${packageName}/`);
   const generated = new GeneratedFiles();
   let compiled: FinishedBuildPlan;
   try {
      compiled = await planCorpusModel(model, root, (overlay) =>
         generated.addAll(overlay),
      );
   } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      return {
         plan: JSON.stringify(
            {
               compileError: normalizer.text(message.split("\n")[0]),
               // The first diagnostic, so a change of cause is a golden diff.
               ...(firstDiagnostic(message)
                  ? {
                       firstDiagnostic: normalizer.text(
                          firstDiagnostic(message)!,
                       ),
                    }
                  : {}),
            },
            null,
            2,
         ),
         build: undefined,
      };
   }
   const addresses = addressesOf(compiled);
   learnAddresses(normalizer, addresses);
   const { connections: _connections, ...collected } = compiled;
   const outcome = derivePackagePlan(collected, null);
   const wirePlan = outcome.plan && {
      ...outcome.plan,
      sources: Object.fromEntries(
         Object.entries(outcome.plan.sources).map(([id, s]) => [
            id,
            { ...s, sql: sqlFingerprint(normalizer, s.sql) },
         ]),
      ),
   };
   return {
      plan: normalizer.json({
         wirePlan,
         // A source refused alone as the plan is derived, which the wire plan
         // then leaves out: an incremental declaration the corpus's DuckDB
         // stand-in cannot honour (incremental_policy's rule 6), say. The
         // compiled internals below still show what it would have planned.
         ...refusedAloneOf(compiled, outcome),
         rollupsKeepingGates: outcome.rollupsKeepingGates,
         internal: internalPlans(compiled),
      }),
      build: renderBuild(
         `${model.label}: build plan`,
         normalizer,
         addresses,
         generated,
      ),
   };
}

/** The golden path stem for a corpus model. */
function stemOf(model: CorpusModel): string {
   // `hammer/<scenario>/<package>/<file>.malloy`
   const [, scenario, ...rest] = model.label.split("/");
   return `corpus/hammer/${scenario}/${rest.join("__").replace(/\.malloy$/, "")}`;
}

const claimed = new Set<string>();
const planned = new Map<string, Planned>();
let root: string;

beforeAll(async () => {
   root = fs.mkdtempSync(path.join(os.tmpdir(), "mat-goldens-corpus-"));
   const { models } = await hammerModels(materializes);
   for await (const model of releasingEach(models)) {
      const stem = stemOf(model);
      if (planned.has(stem)) throw new Error(`two corpus models at ${stem}`);
      planned.set(stem, await planModel(model, root));
   }
}, 180000);

afterAll(async () => {
   await closeCorpus();
   fs.rmSync(root, { recursive: true, force: true });
});

describe("materialization goldens: the hammer persist corpus", () => {
   it("plans every corpus model and matches its goldens", () => {
      // The corpus must be real: a loader regression that found nothing
      // would pass vacuously.
      expect(planned.size).toBeGreaterThan(100);
      const failures: string[] = [];
      for (const [stem, { plan, build }] of planned) {
         for (const [suffix, text] of [
            ["plan.json", plan],
            ["build.sql", build],
         ] as const) {
            const file = `${stem}.${suffix}`;
            claimed.add(file);
            try {
               expectGolden(file, text);
            } catch (error) {
               failures.push(
                  error instanceof Error ? error.message : String(error),
               );
            }
         }
      }
      if (failures.length > 0) {
         throw new Error(
            `${failures.length} corpus golden(s) differ:\n\n${failures.join("\n\n")}`,
         );
      }
   });

   it("leaves no golden that no corpus model produces", () => {
      const stale = unclaimedGoldens("corpus", claimed);
      if (UPDATING) {
         removeGoldens(stale);
         return;
      }
      expect(stale).toEqual([]);
   });
});

/** The findings deriving the plan added: the sources it refused alone. */
function refusedAloneOf(
   compiled: { annotationFindings?: { message: string }[] },
   outcome: { annotationFindings: { message: string }[] },
): { refusedAlone?: unknown[] } {
   const before = new Set(
      (compiled.annotationFindings ?? []).map((f) => f.message),
   );
   const added = outcome.annotationFindings.filter(
      (f) => !before.has(f.message),
   );
   return added.length > 0 ? { refusedAlone: added } : {};
}
