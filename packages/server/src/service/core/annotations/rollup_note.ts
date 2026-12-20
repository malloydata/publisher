// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `#(rollup)` route's key check on a note the rollup planner never
 * reads: one in a `.malloynb` cell, which plans no rollup. A key the route
 * does not read fails the load as `rollup-unknown-key`, and the retired
 * `namespace=`, in any case, as `rollup-retired-key` with the `name=` to write,
 * as the planner refuses both in a `.malloy` file (plan/rollup_plan.ts). A
 * payload that does not parse is the placement check's (annotation_placement.ts).
 */

import type { DocumentLocation } from "@malloydata/malloy";
import {
   payloadsOnRoute,
   ROLLUP_RETIRED_KEY_CODE,
   unreadRouteKeys,
   type AnnotationFinding,
} from "./annotation_reader";
import { namespaceRewrite } from "../../materialization/domain/table_name";
import { parseBounded } from "./motly";

const ROLLUP_UNKNOWN_KEY_CODE = "rollup-unknown-key";

/** The findings on one `#(rollup)` note in a notebook cell; none when it reads cleanly. */
export function rollupNoteFindings(
   text: string,
   at?: DocumentLocation,
): AnnotationFinding[] {
   const [payload] = payloadsOnRoute([text.trimStart()], "rollup");
   if (payload === undefined) return [];
   const { tag, messages } = parseBounded([`# ${payload}`]);
   if (!tag || messages.length > 0) return [];
   const written = text.trim().split(/[\r\n]/, 1)[0] ?? "";
   const finding = (code: string, message: string, rewrite: string) => ({
      route: "rollup",
      outcome: "malformed" as const,
      code,
      message: `\`${written}\`: ${message}`,
      rewrite,
      ...(at ? { at } : {}),
   });
   const grain = (tag.array("grain") ?? [])
      .map((item) => item.text())
      .filter((g): g is string => g !== undefined);
   const findings: AnnotationFinding[] = [];
   // A `-namespace` deletion declares nothing, as on every route.
   const namespaceKey = [...tag.entries()]
      .map(([key]) => key)
      .find((key) => key.toLowerCase() === "namespace" && tag.has(key));
   if (namespaceKey !== undefined) {
      findings.push(
         finding(
            ROLLUP_RETIRED_KEY_CODE,
            `${namespaceKey}= is retired`,
            namespaceRewrite(tag.text(namespaceKey) ?? "", grain),
         ),
      );
   }
   for (const { path, group, near } of unreadRouteKeys(tag, "rollup", {
      countOldForms: true,
   })) {
      if (!group && path === namespaceKey) continue;
      findings.push(
         finding(
            ROLLUP_UNKNOWN_KEY_CODE,
            `\`${path}=\` is not a key \`#(rollup)\` reads, so it does nothing${near ? ` (did you mean \`${near}=\`?)` : ""}`,
            "remove it: #(rollup) reads grain=, name=, storage= and freshness.window= / freshness.fallback=",
         ),
      );
   }
   return findings;
}
