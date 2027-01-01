// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { components } from "../../api";
import { codedLine } from "../core/annotations/annotation_reader";
import { DESCRIPTION_DEPRECATED_CODE } from "../core/annotations/description_note";
import { ANNOTATION_NEAR_MISS_CODE } from "../model/annotation_near_miss";

type Warning = components["schemas"]["PackageWarning"];

/** The harmless annotation mistakes that refuse a new publish and no load. */
const REFUSED_IN_A_NEW_PUBLISH: ReadonlySet<string | undefined> = new Set([
   ANNOTATION_NEAR_MISS_CODE,
   DESCRIPTION_DEPRECATED_CODE,
   "markdown-misplaced",
]);

/** The lines a publish that no host accepted before is refused with, for the annotation findings of its models. */
function newPublishRefusals(findings: readonly Warning[]): string[] {
   return findings
      .filter(({ code }) => REFUSED_IN_A_NEW_PUBLISH.has(code))
      .map(({ model, message, code }) =>
         // `model.malloy line 3: …`, as the load gate's lines are.
         codedLine(
            `${model}${message.startsWith("line ") ? " " : ": "}${message}`,
            code!,
         ),
      );
}

/**
 * Every strict-at-publish check joined into one 400 message, or undefined when
 * the package is publishable: explores, the package manifest's persistence
 * policy, and the load gate's text (every invalid materialization annotation,
 * persist-target collisions,
 * invalid incremental refresh and pre-aggregation). At startup/reload the explores and manifest
 * policy only warn (fail-safe); the rest fail the load too (package_load_gates).
 * Unless its host `accepted` the version before, {@link newPublishRefusals} too.
 */
export function formatPublishRejections(
   pkg: {
      formatInvalidExplores(): string;
      formatInvalidPersistencePolicy(): string;
      formatLoadGateText(): string;
      annotationNearMissWarnings(): readonly Warning[];
   },
   { accepted = false }: { accepted?: boolean } = {},
): string | undefined {
   const message = [
      pkg.formatInvalidExplores(),
      pkg.formatInvalidPersistencePolicy(),
      pkg.formatLoadGateText(),
      ...(accepted ? [] : newPublishRefusals(pkg.annotationNearMissWarnings())),
   ]
      .filter(Boolean)
      .join("\n");
   return message || undefined;
}
