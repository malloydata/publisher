// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * DEPRECATED: the package warnings that name a deprecated format, so an
 * author knows to move off it. Each is one entry of
 * {@link deprecatedFormatWarnings}, which the package spreads into its
 * warnings at one call site, and each warning is also one use counted by
 * {@link recordDeprecatedFormatUsage}; removing a format is deleting its entry
 * here.
 */

import { components } from "../../api";
import {
   GIVENS_DOCS_URL,
   MATERIALIZATION_MIGRATION_DOCS_URL,
} from "../../constants";
import {
   recordDeprecatedUsage,
   type DeprecatedFeature,
} from "../../deprecated_usage_metrics";
import {
   DEPRECATED_PREAGGREGATE_ANNOTATION_CODE,
   deprecatedRouteCode,
} from "../annotation_reader";
import { FILTER_ROUTE } from "../filter";
import type { Model } from "../model";
import { isMalloynbPath } from "./malloynb";

type ApiPackageWarning = NonNullable<
   components["schemas"]["Package"]["warnings"]
>[number];

/** `PackageWarning.code` of a `.malloynb` notebook's deprecated-format warning. */
const DEPRECATED_MALLOYNB_NOTEBOOK = "deprecated-malloynb-notebook";
/** `PackageWarning.code` of a source's deprecated `#(filter)` annotations warning. */
const DEPRECATED_FILTER = deprecatedRouteCode(FILTER_ROUTE);
/** `PackageWarning.code` of a measure's deprecated `#@ preaggregate` warning. */
const DEPRECATED_PREAGGREGATE_ANNOTATION =
   DEPRECATED_PREAGGREGATE_ANNOTATION_CODE;

/** One deprecated format's warnings over a package's models. */
type DeprecatedLint = (
   models: ReadonlyMap<string, Model>,
) => ApiPackageWarning[];

const malloynbNotebooks: DeprecatedLint = (models) =>
   Array.from(models.keys())
      .filter(isMalloynbPath)
      .map((modelPath) => ({
         model: modelPath,
         code: DEPRECATED_MALLOYNB_NOTEBOOK,
         severity: "warn" as const,
         message:
            `${modelPath} is a .malloynb notebook, a deprecated format. ` +
            `Convert it to a .malloy report.`,
      }));

/**
 * One per source a file declares deprecated `#(filter)` annotations on, naming
 * that file (`model`) and the source (`subject`). A source that only inherits
 * a filter (an `extend`) or arrives by import is not reported: the fix is in
 * the declaring file, which is reported once
 * (`Model.declaredFilterSourceNames`). Hidden models are reported too: a filter
 * there is still deprecated syntax to migrate.
 */
const filterAnnotations: DeprecatedLint = (models) =>
   Array.from(models).flatMap(([modelPath, model]) =>
      model.declaredFilterSourceNames().map((name) => ({
         model: modelPath,
         subject: name,
         code: DEPRECATED_FILTER,
         severity: "warn" as const,
         message:
            `Source ${name} uses deprecated #(filter) annotations. Replace them ` +
            `with given: runtime parameters (see ${GIVENS_DOCS_URL}).`,
      })),
   );

/**
 * One per `#@ preaggregate` line a file declares on a measure, naming the
 * source (`subject`), the measure and the exact `#(rollup)` line it is read
 * and built as: `#@ preaggregate` is a deprecated synonym, not retired.
 */
const preaggregateAnnotations: DeprecatedLint = (models) =>
   Array.from(models).flatMap(([modelPath, model]) =>
      model
         .declaredDeprecatedPersistAnnotations()
         .map(({ source, measure, rollup }) => ({
            model: modelPath,
            subject: source,
            code: DEPRECATED_PREAGGREGATE_ANNOTATION,
            severity: "warn" as const,
            message:
               `Measure \`${measure}\` on source \`${source}\` uses ` +
               `\`#@ preaggregate\`, a deprecated synonym of \`#(rollup)\`: ` +
               (rollup !== undefined
                  ? `it is read and built exactly as \`${rollup}\`. `
                  : `it is read as \`#(rollup)\`. `) +
               `Write \`#(rollup)\` instead (see ` +
               `${MATERIALIZATION_MIGRATION_DOCS_URL}#preaggregate).`,
         })),
   );

const DEPRECATED_LINTS: readonly {
   feature: DeprecatedFeature;
   lint: DeprecatedLint;
   /**
    * Whether the warning is shown. Usage is counted either way, as the
    * evidence for when to start warning. Absent: always shown.
    */
   shown?: () => boolean;
}[] = [
   { feature: "malloynb", lint: malloynbNotebooks },
   { feature: "filter_annotation", lint: filterAnnotations },
   { feature: "preaggregate_annotation", lint: preaggregateAnnotations },
];

/** Every deprecated format's warnings, in registry order. */
export function deprecatedFormatWarnings(
   models: ReadonlyMap<string, Model>,
): ApiPackageWarning[] {
   return DEPRECATED_LINTS.flatMap(({ lint, shown }) =>
      shown === undefined || shown() ? lint(models) : [],
   );
}

/**
 * Count each deprecated-format warning as one use of its feature: a
 * `.malloynb` file, a source declaring `#(filter)`, or a `#@ preaggregate`
 * line on a measure, whether or not its warning is shown.
 * Called once per load
 * or reload; the warnings themselves are computed per request, so they are
 * not where to count.
 */
export function recordDeprecatedFormatUsage(
   models: ReadonlyMap<string, Model>,
): void {
   for (const { feature, lint } of DEPRECATED_LINTS) {
      recordDeprecatedUsage(feature, lint(models).length);
   }
}
