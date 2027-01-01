// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What a package's `publisher.json`, and the skills and workflows it names, say. */

import * as fs from "fs";
import * as path from "path";
import { pathToFileURL } from "url";
import { installRecordPath, normalizeModelPath } from "../../../constants";
import { PackageManifestError } from "../../../errors";
import { readPackageURL } from "../../../utils";
import {
   assertQueryMetadataStrings,
   materializationWithQueryMetadata,
   type PackageMaterializationConfig,
   type PackageScope,
   parsePackageMaterialization,
   readPackageManifest,
   refuseUnknownMaterializationKeys,
   resolveExplores,
   resolvePackageQueryMetadata,
   resolvePackageScope,
} from "../../core/package_manifest";
import { boundedDeclaration } from "../../core/package_revision";
import {
   agentsNotReadFindings,
   declaredDeprecatedManifestKeys,
   type DeprecatedManifestKey,
} from "../../deprecated/manifest_keys";
import type { ApiPackageWarning } from "../../governance/classification";
import {
   isReportEligiblePath,
   readReportTagOfText,
} from "../../reports/report";
import {
   readPackageWorkflows,
   servedContentShas,
   workflowsToWire,
} from "../../skills/package_workflows";
import {
   ignoredRetrievalWarnings,
   type PackageRetrievalSettings,
   readPackageRetrieval,
} from "../package_retrieval_settings";
import type { WorkflowsRead } from "./protocol";
import type { Walked } from "./served_content_sha";

/** The install location the server recorded for the package, if any. */
async function readInstallRecord(
   packagePath: string,
): Promise<string | undefined> {
   try {
      const raw = await fs.promises.readFile(
         installRecordPath(
            path.dirname(packagePath),
            path.basename(packagePath),
         ),
         "utf8",
      );
      const record: unknown = JSON.parse(raw);
      const location =
         typeof record === "object" && record !== null
            ? (record as { location?: unknown }).location
            : undefined;
      return typeof location === "string" && location !== ""
         ? location
         : undefined;
   } catch {
      return undefined;
   }
}

/**
 * Which declared `explores` entries are reports, read from each file's text
 * before the compile because the manifest is resolved first. Never throws.
 */
async function declaredReportPaths(
   packagePath: string,
   declared: unknown,
   modelPaths: readonly string[],
): Promise<Set<string>> {
   const reports = new Set<string>();
   if (!Array.isArray(declared)) return reports;
   const known = new Set(modelPaths);
   for (const entry of declared) {
      if (typeof entry !== "string") continue;
      const modelPath = normalizeModelPath(entry);
      if (!known.has(modelPath) || !isReportEligiblePath(modelPath)) continue;
      try {
         const text = await readPackageURL(
            packagePath,
            pathToFileURL(path.join(packagePath, modelPath)),
         );
         if (readReportTagOfText(text).status === "report")
            reports.add(modelPath);
      } catch {
         // Unreadable: not a report as far as the advice goes.
      }
   }
   return reports;
}

/** A walk of the skill sets and workflows that a manifest declares, to make on a worker. */
export interface WorkflowsJob {
   packagePath: string;
   declaration: unknown;
   bundledSkillNames: readonly string[];
   /** The hashes of the files that it serves are wanted too: they take a read of each. */
   withShas: boolean;
}

export interface WalkedWorkflows {
   workflowsRead: WorkflowsRead;
   contentShas: ReadonlyMap<string, string>;
}

export function walkWorkflows(job: WorkflowsJob): WalkedWorkflows {
   const walk = readPackageWorkflows(
      job.packagePath,
      job.declaration as Parameters<typeof readPackageWorkflows>[1],
      job.bundledSkillNames,
   );
   return {
      workflowsRead: { walk: workflowsToWire(walk) },
      contentShas: job.withShas ? servedContentShas(walk) : new Map(),
   };
}

/** How the caller has the workflows read. */
interface ReadWorkflows {
   bundledSkillNames: readonly string[];
   /** Makes the walk elsewhere: it is synchronous, and long for many skills. */
   walk?: (declaration: unknown) => Promise<WalkedWorkflows>;
}

/**
 * Parse publisher.json. Takes `modelPaths` because a root `index.malloy`
 * supplies the discovery surface when `explores` is absent (see
 * {@link resolveExplores}).
 */
export async function readPackageMetadata(
   packagePath: string,
   modelPaths: readonly string[],
   readWorkflows: ReadWorkflows | undefined,
): Promise<{
   name?: string;
   description?: string;
   location?: string;
   explores?: string[];
   queryableSources?: "declared" | "all";
   manifestLocation?: string | null;
   materialization?: PackageMaterializationConfig | null;
   scope?: PackageScope;
   manifestWarnings?: string[];
   deprecatedManifestKeys?: DeprecatedManifestKey[];
   retrieval?: PackageRetrievalSettings;
   manifestFindings?: ApiPackageWarning[];
   workflowsRead?: WorkflowsRead;
   /** What the walk read that the source content sha covers; the sha itself waits for the compile. */
   walked?: Walked;
}> {
   // A manifest that is not a readable JSON object is a PackageManifestError
   // (424), not a bare SyntaxError the pool would report as a worker outage.
   const read = await readPackageManifest(packagePath);
   if (!("manifest" in read)) throw new PackageManifestError(read.message);
   const parsed = read.manifest as {
      name?: string;
      description?: string;
      location?: unknown;
      explores?: string[];
      queryableSources?: unknown;
      manifestLocation?: unknown;
      materialization?: unknown;
      scope?: unknown;
      queryMetadata?: unknown;
      retrieval?: unknown;
      agents?: unknown;
      skillSets?: unknown;
      workflows?: unknown;
   };
   // Read before the compile, which answers the main thread's schema fetches
   // between awaits that a synchronous walk would stall.
   let workflowsRead: WorkflowsRead | undefined;
   let walked: Walked | undefined;
   if (readWorkflows) {
      const declaration = boundedDeclaration(parsed);
      // What is not declared, or cannot be read, takes no walk.
      const isWalked = typeof declaration.value === "object";
      if (readWorkflows.walk && isWalked) {
         const found = await readWorkflows.walk(declaration.value);
         ({ workflowsRead } = found);
         walked = {
            walk: {
               sets: new Map(),
               workflows: new Map(),
               contentShas: new Map(found.contentShas),
            },
         };
      } else {
         const walk = readPackageWorkflows(
            packagePath,
            declaration.value,
            readWorkflows.bundledSkillNames,
         );
         workflowsRead = { walk: workflowsToWire(walk) };
         walked = { walk };
      }
      walked = {
         ...walked,
         ...(declaration.sha !== undefined && {
            declarationSha: declaration.sha,
         }),
      };
   }
   // Scope has two homes (canonical `materialization.scope`, deprecated root);
   // an invalid value or a conflict throws.
   const scope = resolvePackageScope(parsed.scope, parsed.materialization);
   // A key under `materialization` nothing reads, or a `freshness` at the
   // root, fails the load (freshness v1, checks 7 and 8).
   refuseUnknownMaterializationKeys(parsed);
   // Query metadata migrates the other way (canonical root, deprecated
   // `materialization.queryMetadata`); a conflict only warns.
   const queryMetadata = resolvePackageQueryMetadata(
      parsed.queryMetadata,
      parsed.materialization,
   );
   // An explicit `explores`, or the `index.malloy` convention where the
   // manifest is silent; downstream cannot tell which, and should not.
   const explores = resolveExplores({
      declaredExplores: parsed.explores,
      declaredQueryableSources: parsed.queryableSources,
      modelPaths,
      reportPaths: await declaredReportPaths(
         packagePath,
         parsed.explores,
         modelPaths,
      ),
   });
   // A value of the winning home that is not a string fails the load.
   assertQueryMetadataStrings(queryMetadata.queryMetadata, queryMetadata.home);
   const manifestWarnings = [
      ...scope.warnings,
      ...queryMetadata.warnings,
      ...explores.warnings,
      // `retrieval` keys an earlier release read: the package loads, they do nothing.
      ...ignoredRetrievalWarnings(parsed.retrieval),
   ];
   return {
      name: parsed.name,
      description: parsed.description,
      // Only from the server's own record outside the package directory (see
      // Environment.writePackageManifest), never from package content: a
      // reload re-fetches from this value, so only the server may set it.
      location: await readInstallRecord(packagePath),
      explores: explores.explores,
      // Fail-safe: anything but an explicit "all" keeps the query boundary.
      queryableSources: parsed.queryableSources === "all" ? "all" : "declared",
      // URI of the control-plane build manifest; the main thread binds it.
      manifestLocation:
         typeof parsed.manifestLocation === "string"
            ? parsed.manifestLocation
            : null,
      // Persistence policy: `schedule`/`freshness` are for the control plane,
      // `queryMetadata` for this server.
      materialization: materializationWithQueryMetadata(
         parsePackageMaterialization(parsed.materialization),
         queryMetadata.queryMetadata,
      ),
      scope: scope.scope,
      manifestWarnings:
         manifestWarnings.length > 0 ? manifestWarnings : undefined,
      deprecatedManifestKeys: declaredDeprecatedManifestKeys(parsed),
      // Validated and read here so a bad key or unreadable prompt file fails
      // the load by name, and a prompt edit takes effect on reload.
      retrieval: await readPackageRetrieval(packagePath, parsed.retrieval),
      // Findings with a code, which a manifestWarning has none of.
      manifestFindings: agentsNotReadFindings(parsed),
      workflowsRead,
      walked,
   };
}
