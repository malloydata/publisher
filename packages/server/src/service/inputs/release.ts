// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The release this server is, as an input contract records what captured it
 * (`capturedBy`, docs/inputs.md, "A contract captured by another release").
 */

import { createRequire } from "module";
import { SERVER_VERSION } from "../../version";
import type { ContractRelease } from "./contract";

let release: ContractRelease | undefined;

/** This server's release: Publisher's version and the Malloy it runs. */
export function currentRelease(): ContractRelease {
   if (release) return release;
   let malloy: string | undefined;
   try {
      malloy = (
         createRequire(import.meta.url)("@malloydata/malloy/package.json") as {
            version?: unknown;
         }
      ).version as string | undefined;
   } catch {
      // A bundle that cannot resolve it records Publisher's version alone.
   }
   release = {
      publisher: SERVER_VERSION,
      ...(typeof malloy === "string" ? { malloy } : {}),
   };
   return release;
}

/** `r` as text for a finding: `Publisher 0.25.0 (Malloy 0.0.442)`. */
export function releaseText(r: ContractRelease | undefined): string {
   if (!r) return "a release before 0.26.0, which did not record itself";
   return `Publisher ${r.publisher}${r.malloy ? ` (Malloy ${r.malloy})` : ""}`;
}
