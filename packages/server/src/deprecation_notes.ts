// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * How a deprecated use is signalled, from the register
 * (deprecations/registry.ts): the counter
 * (`publisher_deprecated_usage_total{feature}`), the warning a use logs, and
 * the `Deprecation` and `Link` headers of a deprecated response. Every
 * deprecation warning and header goes through here (the server's ESLint
 * config refuses a hand-set `Deprecation` header or a hand-written
 * "deprecated" warning), so its text and code live in one place.
 *
 * It sits beside the register, not in deprecations/, because it logs and
 * counts: deprecations/ imports nothing from the rest of the server, so it
 * stays a leaf of the directory graph (import_cycles.spec.ts).
 */

import type express from "express";
import {
   firstDeprecationLog,
   recordDeprecatedUsage,
} from "./deprecated_usage_metrics";
import { logger } from "./logger";
import {
   DEPRECATIONS,
   type DeprecatedFeature,
   type DeprecationId,
} from "./deprecations/registry";
import type { Deprecation, Use } from "./deprecations/types";

/** The response header that marks a deprecated route (RFC 9745). */
const DEPRECATION_HEADER = "Deprecation";

/** The register's use for `feature`, `config:<name>` read as `config:<old name>`. */
export function registeredUse(feature: DeprecatedFeature): {
   entry: Deprecation;
   use: Use;
} {
   const find = (name: string) => {
      for (const entry of DEPRECATIONS as readonly Deprecation[]) {
         const use = entry.uses.find((u) => u.feature === name);
         if (use) return { entry, use };
      }
      return undefined;
   };
   const found =
      find(feature) ??
      (feature.startsWith("config:") ? find("config:<old name>") : undefined);
   if (!found) throw new Error(`No register entry counts ${feature}`);
   return found;
}

/** `text` with each `{{name}}` filled from `vars`. */
function filled(text: string, vars: Readonly<Record<string, string>>): string {
   return text.replace(/\{\{(\w+)\}\}/g, (whole, name: string) =>
      name in vars ? vars[name] : whole,
   );
}

export interface NoteOptions {
   /** Uses to count; 0 when another seam counts them. Default 1. */
   count?: number;
   /**
    * What the warning is about, after its code: logged once per process for
    * each lineage. Absent, it is logged on every call.
    */
   lineage?: readonly string[];
   /** The log line's fields, after `code` when the warning has one. */
   fields?: Readonly<Record<string, unknown>>;
   /** The values of the warning's `{{name}}` placeholders. */
   vars?: Readonly<Record<string, string>>;
}

/**
 * Count a deprecated use and log its warning from the register, once per
 * lineage when one is given.
 */
export function noteDeprecated(
   feature: DeprecatedFeature,
   options: NoteOptions = {},
): void {
   const { use } = registeredUse(feature);
   recordDeprecatedUsage(feature, options.count ?? 1);
   const warning = use.warning;
   if (!warning) return;
   if (
      options.lineage !== undefined &&
      !firstDeprecationLog([warning.code ?? feature, ...options.lineage])
   ) {
      return;
   }
   const fields =
      warning.code !== undefined
         ? { code: warning.code, ...options.fields }
         : options.fields;
   const text = filled(warning.text, options.vars ?? {});
   if (fields === undefined) logger.warn(text);
   else logger.warn(text, fields);
}

/**
 * The register's warning for `feature`, its placeholders filled, for a
 * deprecation that surfaces as a coded package warning rather than a log
 * line: the caller attaches it to the package, and {@link
 * recordDeprecatedFindings} counts it by its code.
 */
export function deprecationWarning(
   feature: DeprecatedFeature,
   vars: Readonly<Record<string, string>> = {},
): { code: string; text: string } {
   const { warning } = registeredUse(feature).use;
   if (warning?.code === undefined) {
      throw new Error(`The register gives ${feature} no coded warning`);
   }
   return { code: warning.code, text: filled(warning.text, vars) };
}

/**
 * The generic refusal of a guard: what to write instead, from its register
 * row's `replacement`. A tombstone's exact rewrite goes at its `removeIn`;
 * this is what the refusal says after.
 */
export function guardRefusal(id: DeprecationId): string {
   const entry = (DEPRECATIONS as readonly Deprecation[]).find(
      (e) => e.id === id,
   );
   if (entry?.kind !== "guard") {
      throw new Error(`The register has no guard ${id}`);
   }
   return `write ${entry.replacement}`;
}

/** Narrower than `express.Response` so tests can pass a stub. */
export interface HeaderSetter {
   setHeader(name: string, value: string): unknown;
}

/**
 * Mark a response deprecated: `Deprecation: true`, and a `Link` to the
 * migration when the register names one. Counts nothing.
 */
export function setDeprecationHeaders(
   res: HeaderSetter,
   feature: DeprecatedFeature,
): void {
   res.setHeader(DEPRECATION_HEADER, "true");
   const { use } = registeredUse(feature);
   if (use.link !== undefined) {
      res.setHeader(
         "Link",
         `<${use.link}>; rel="deprecation"; type="text/markdown"`,
      );
   }
}

/** Mark a response deprecated and count the request. */
export function deprecatedResponse(
   res: HeaderSetter,
   feature: DeprecatedFeature,
): void {
   setDeprecationHeaders(res, feature);
   recordDeprecatedUsage(feature);
}

/**
 * Middleware for a deprecated route: marks every response and counts every
 * request as `feature`.
 */
export function markDeprecated(
   feature: DeprecatedFeature,
): express.RequestHandler {
   registeredUse(feature); // fail at route registration on an unknown feature
   return (_req, res, next) => {
      deprecatedResponse(res, feature);
      next();
   };
}

/** The features counted from a package warning code (`Use.findingCodes`). */
const FEATURE_OF_FINDING: ReadonlyMap<string, DeprecatedFeature> = new Map(
   (DEPRECATIONS as readonly Deprecation[]).flatMap((entry) =>
      entry.uses.flatMap((use) =>
         (use.findingCodes ?? []).map(
            (code) => [code, use.feature as DeprecatedFeature] as const,
         ),
      ),
   ),
);

/**
 * Count the deprecated uses a package's warnings name, once per warning:
 * called once per package load accepted for serving.
 */
export function recordDeprecatedFindings(
   warnings: ReadonlyArray<{ code?: string }> | undefined,
): void {
   for (const { code } of warnings ?? []) {
      const feature =
         code === undefined ? undefined : FEATURE_OF_FINDING.get(code);
      if (feature !== undefined) recordDeprecatedUsage(feature);
   }
}
