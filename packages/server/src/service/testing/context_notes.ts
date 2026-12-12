// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What `get_context` says about a package's latest data run (D5): every
 * reader-facing test that failed or did not run, as a warning an agent
 * carries into its answer. A maintainer-facing result stays on the package's
 * warnings and `GET …/test-results`. Counts and codes only, never a value,
 * and a gated source's counts only to a caller whose givens pass its lock
 * (D6): MCP carries no bypass.
 */

import type { GivenValue } from "@malloydata/malloy";
import { forReader } from "./results";
import { testResults } from "./results_store";

/** The package as `get_context` holds it. */
interface ContextPackage {
   getVersionId(): string | undefined;
   getSourceContentSha(): string;
   getModel(modelPath: string):
      | {
           lockOutcome(
              sourceName: string,
              givens: Readonly<Record<string, GivenValue>>,
              options?: { secureOnly?: boolean },
           ): Promise<string>;
        }
      | undefined;
}

export async function readerTestNotes(
   environment: string,
   packageName: string,
   pkg: ContextPackage,
   /** The caller's givens; absent, no gated source's counts are shown. */
   givens?: Readonly<Record<string, GivenValue>>,
): Promise<string[]> {
   const stored = testResults.latest(
      environment,
      packageName,
      pkg.getVersionId(),
      pkg.getSourceContentSha(),
   );
   const results = await forReader(stored, {
      bypass: false,
      ...(givens
         ? {
              passesLock: async (model: string, source: string) =>
                 (await pkg
                    .getModel(model)
                    ?.lockOutcome(source, givens, { secureOnly: true })) ===
                 "admit",
           }
         : {}),
   });
   return results
      .filter(
         (r) =>
            r.audience === "readers" &&
            (r.status === "failed" || r.status === "not_run"),
      )
      .map((r) => {
         const what =
            r.status === "failed"
               ? `Data test ${r.name} ${r.message}`
               : `Data test ${r.name} ${r.message}, so ${r.subject} is unchecked`;
         const means = r.description ? ` ${r.description}.` : "";
         const affects =
            r.status === "failed" && r.affects.length > 0
               ? ` Answers that read ${r.affects.slice(0, 8).join(", ")}${r.affects.length > 8 ? ` and ${r.affects.length - 8} more` : ""} may be wrong; say so when you use them.`
               : "";
         return `${what}.${means}${affects} (as of ${r.ranAt})`;
      });
}
