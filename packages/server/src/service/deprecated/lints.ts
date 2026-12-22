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
import { GIVENS_DOCS_URL } from "../../constants";
import {
   recordDeprecatedUsage,
   type DeprecatedFeature,
} from "../../deprecations/deprecated_usage_metrics";
import { deprecatedRouteCode } from "../core/annotations/annotation_reader";
import { FILTER_ROUTE } from "../governance/filter";
import type { Model } from "../package/model";

type ApiPackageWarning = NonNullable<
   components["schemas"]["Package"]["warnings"]
>[number];

/** `PackageWarning.code` of a source's deprecated `#(filter)` annotations warning. */
const DEPRECATED_FILTER = deprecatedRouteCode(FILTER_ROUTE);

/** One deprecated format's warnings over a package's models. */
type DeprecatedLint = (
   models: ReadonlyMap<string, Model>,
) => ApiPackageWarning[];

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

const DEPRECATED_LINTS: readonly {
   feature: DeprecatedFeature;
   code: string;
   lint: DeprecatedLint;
}[] = [
   {
      feature: "filter_annotation",
      code: DEPRECATED_FILTER,
      lint: filterAnnotations,
   },
];

/** Every deprecated format's warnings, in registry order. */
export function deprecatedFormatWarnings(
   models: ReadonlyMap<string, Model>,
): ApiPackageWarning[] {
   return DEPRECATED_LINTS.flatMap(({ lint }) => lint(models));
}

/**
 * Count each deprecated-format warning among `warnings` as one use of its feature: a
 * source declaring `#(filter)`. Called once per load
 * or reload; the warnings themselves are computed per request, so they are
 * not where to count.
 */
export function recordDeprecatedFormatUsage(
   warnings: readonly ApiPackageWarning[],
): void {
   for (const { feature, code } of DEPRECATED_LINTS) {
      const uses = warnings.filter((warning) => warning.code === code);
      recordDeprecatedUsage(feature, uses.length);
   }
}

/**
 * Count each `.malloynb` file a load or reload left out as one use of
 * `malloynb`. The format is no longer read, but it is still counted, so an
 * operator can see which installs still carry notebooks to rewrite.
 */
export function recordIgnoredNotebooks(count: number): void {
   recordDeprecatedUsage("malloynb", count);
}
