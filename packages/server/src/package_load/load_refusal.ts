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
 * thread reads), and nothing in it can raise a freshness finding, which the
 * main thread's gate adds to the same text (so one refusal lists both). The
 * author SQL check, which runs ahead of the gate and needs
 * DuckDB and the main thread's connections, is shipped as each model's
 * author SQL inventory for the main thread to judge.
 */

import type { ModelDef } from "@malloydata/malloy";
import { MODEL_FILE_SUFFIX } from "../constants";
import type { AnnotationFinding } from "../service/annotation_reader";
import type { AuthorSqlInventory } from "../service/author_sql_inventory";
import { authorSqlInventory } from "../service/author_sql_inventory";
import type { PersistNameProblem } from "../service/materialization/domain/package_plan";
import {
   loadGateText,
   nearMissGateLines,
} from "../service/materialization/plan/load_gate_text";
import { persistNameProblems } from "../service/materialization/plan/persist_annotation_validation";
import {
   atFileLine,
   modelAnnotationFindings,
} from "../service/model_annotation_findings";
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
   materialization?: { schedule?: unknown; freshness?: unknown } | null,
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
   if (mayRaiseFreshnessFindings(models, materialization)) return undefined;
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
            nearMiss: models.flatMap(nearMissLines),
            nameProblems,
         },
      },
      { versionScoped },
   );
   if (!gateText) return undefined;
   return {
      gateText,
      // As the hydrated model reads it (Model.authorSqlInventory).
      authorSql: models.map((model) => [
         model.modelPath,
         (model.authorSql as AuthorSqlInventory | undefined) ??
            authorSqlInventory(model.modelDef ?? {}),
      ]),
   };
}

/**
 * Whether the freshness checks could find anything, conservatively: the
 * package declares a schedule or a default window, or a model's text names
 * freshness. The main thread judges such a package, whose gate text adds
 * the freshness lines to the plan's.
 */
function mayRaiseFreshnessFindings(
   models: readonly SerializedModel[],
   materialization:
      | { schedule?: unknown; freshness?: unknown }
      | null
      | undefined,
): boolean {
   if (materialization?.schedule != null) return true;
   if (materialization?.freshness != null) return true;
   return models.some((model) => model.modelSourceText?.includes("freshness"));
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
      findings.map((finding) => atFileLine(finding, cells)),
   );
}
