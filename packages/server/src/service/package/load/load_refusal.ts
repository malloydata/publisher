// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A load the package's invalid annotations refuse, decided in the load
 * worker, so the main thread never hydrates a package only to refuse it.
 *
 * The text is the one the main thread's load gate fails with
 * (`Package.formatLoadGateText`): the same plan, each model's near misses as
 * the hydrated model places them, and the raw text's `name=` problems. The
 * worker decides only where nothing ahead of that gate can fail the load
 * first: every model compiled, the plan was derived here, and the package
 * declares no extract (whose re-rooted files and bound connections the main
 * thread reads). The freshness findings the main thread's gate adds come
 * after the plan's lines, as there, so one refusal lists both. The author
 * SQL check, which runs ahead of the gate and needs
 * DuckDB and the main thread's connections, is shipped as each model's
 * author SQL inventory for the main thread to judge.
 */

import type { ModelDef } from "@malloydata/malloy";
import { MODEL_FILE_SUFFIX } from "../../../constants";
import type { AnnotationFinding } from "../../core/annotations/annotation_reader";
import type { AuthorSqlInventory } from "../../model/author_sql_inventory";
import { withoutTestRunFindings } from "../../testing/test_files";
import { packageTestFindings } from "../../testing/test_discovery";
import { authorSqlInventory } from "../../model/author_sql_inventory";
import type { PersistNameProblem } from "../../materialization/domain/package_plan";
import {
   freshnessGateFindings,
   freshnessGateLines,
   loadGateText,
   nearMissGateLines,
} from "../../materialization/plan/load_gate_text";
import { persistNameProblems } from "../../materialization/plan/persist_annotation_validation";
import {
   atFileLine,
   modelAnnotationFindings,
} from "../../model/model_annotation_findings";
import type {
   LoadPackageRequest,
   LoadRefusal,
   SerializedModel,
   WorkerBuildPlan,
} from "./protocol";

/**
 * The refusal of a `refuseInvalidAnnotations` load, or undefined when the
 * package's annotations are valid or the main thread must judge it.
 */
export function workerLoadRefusal(
   job: Pick<
      LoadPackageRequest,
      | "refuseInvalidAnnotations"
      | "rewrites"
      | "extractBound"
      | "extractReaderStored"
   >,
   models: readonly SerializedModel[],
   buildPlan: WorkerBuildPlan | undefined,
   versionScoped: boolean,
   /**
    * The package's `materialization`, which the freshness checks read. A
    * package with a schedule is left to the main thread, which reads a
    * schedule's gaps (check 9) with the cron evaluator a worker does not
    * load.
    */
   materialization: Parameters<typeof freshnessGateFindings>[1] = null,
   /** Its `#(index)` dimensions, walked only for a load the plan refuses. */
   indexes: () => Parameters<typeof freshnessGateFindings>[2] = () => [],
): LoadRefusal | undefined {
   if (!job.refuseInvalidAnnotations || !buildPlan?.ok) return undefined;
   if (
      (job.rewrites?.length ?? 0) > 0 ||
      (job.extractBound?.length ?? 0) > 0 ||
      (job.extractReaderStored?.length ?? 0) > 0
   ) {
      return undefined;
   }
   if (models.some((model) => model.compilationError)) return undefined;
   if (materialization?.schedule != null) return undefined;
   const nameProblems: PersistNameProblem[] = [];
   for (const model of models) {
      if (!model.modelPath.endsWith(MODEL_FILE_SUFFIX)) continue;
      if (model.modelSourceText === undefined) return undefined;
      nameProblems.push(
         ...persistNameProblems(model.modelSourceText, model.modelPath),
      );
   }
   const gateText = loadGateText(
      {
         ...buildPlan.packagePlan,
         modelGateLines: {
            nearMiss: [
               ...models.flatMap(nearMissLines),
               ...packageTestFindings(
                  models
                     .filter((m) => m.modelPath.endsWith(MODEL_FILE_SUFFIX))
                     .map((m) => ({
                        modelPath: m.modelPath,
                        tests: m.testInventory?.written ?? [],
                        text: m.modelSourceText,
                     })),
               ).flatMap(([modelPath, findings]) =>
                  nearMissGateLines(modelPath, findings),
               ),
            ],
            nameProblems,
         },
      },
      { versionScoped },
   );
   if (!gateText) return undefined;
   return {
      // The enforceable freshness findings after the plan's lines, as the
      // main thread's gate adds them (`PackageMaterialization.loadGateText`).
      gateText: [
         gateText,
         ...freshnessGateLines(
            freshnessGateFindings(
               buildPlan.packagePlan,
               materialization,
               indexes(),
            ),
         ),
      ].join("\n"),
      // As the hydrated model reads it (Model.authorSqlInventory).
      authorSql: models.map((model) => [
         model.modelPath,
         (model.authorSql as AuthorSqlInventory | undefined) ??
            authorSqlInventory(model.modelDef ?? {}),
      ]),
   };
}

/** A model's load-failing near misses, as `Model.annotationNearMisses` places them. */
function nearMissLines(model: SerializedModel): string[] {
   const modelDef = model.modelDef as ModelDef | undefined;
   if (!modelDef) return [];
   const findings =
      (model.annotationFindings as AnnotationFinding[] | undefined) ??
      modelAnnotationFindings(modelDef, {
         notebook: model.modelType === "notebook",
      });
   const cells = model.notebookCells?.map((cell) => ({
      line: cell.line,
      modelDef: cell.cellModelDef as ModelDef | undefined,
   }));
   return nearMissGateLines(
      model.modelPath,
      withoutTestRunFindings(model.modelPath, findings).map((finding) =>
         atFileLine(finding, cells),
      ),
   );
}
