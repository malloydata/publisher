// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   type LoadFinding,
   statusFinding,
   strictPublishDefault,
} from "../service/inputs/binding_check";
import {
   contractLoadInputs,
   requestContractLocation,
} from "../service/inputs/contract_location";
import {
   type BindingRecord,
   parseBindingRecord,
   recordVerdicts,
} from "../service/inputs/binding_record";
import {
   loadCancelledByClient,
   outsideAnyLoad,
   throwIfLoadAborted,
   waitUnlessAborted,
   withPackageLoadDeadline,
} from "../service/sessions/package_load_deadline";
import { assertEnvironmentWritable } from "../service/logs/builtin_environment";
import {
   recordPackageReload,
   type ReloadTrigger,
} from "../service/server_root/package_state_metrics";
import { components } from "../api";
import { getVersionPromotionMode } from "../config";
import { recordDeprecatedUsage } from "../deprecations/deprecated_usage_metrics";
import {
   noteDeprecated,
   setDeprecationHeaders,
   type HeaderSetter,
} from "../deprecations/deprecation_notes";
import {
   InputsRefusedError,
   BadRequestError,
   internalErrorToHttpError,
   DryRunCapacityError,
   PackageAdmissionRefusedError,
   PackageVersionError,
   BuildPlanUnavailableError,
   VersionRegistryUnboundError,
} from "../errors";
import { logger } from "../logger";
import { withCompileReason } from "../model_compiles";
import { assertSafePackageName } from "../path_safety";
import { redactLocation } from "../redaction";
import type { RetrievalService } from "../retrieval/service";
import type { PackageAdmin } from "../service/server_root/environment_ports";
import type { Environment } from "../service/environment/environment";
import type { Package } from "../service/package/package";
import type { ManifestPreread } from "../service/materialization";
import { isGuardedHttpsManifest } from "../service/package_sources/https_fetch";
import { formatPublishRejections } from "../service/package/publish_checks";
import { refuseUnderSimulation } from "../service/core/simulation";
import {
   type PackageDryRunOutcome,
   recordPackageDryRun,
} from "../package_load_metrics";
import type { PackageFetched } from "../service/package_sources";
import type { VersionService } from "../service/versions/version_service";
import {
   isManifestLocation,
   type ManifestRequest,
   versionManifestRequest,
} from "../service/versions/manifest_location";
import {
   changedFields,
   sameLocation,
} from "../service/package/versioned_patch";
import { admitPatch } from "../service/package/package_patch";
import { plansAnyTable } from "../service/materialization";
import { loadedPackage } from "./loaded_package";
import {
   parseEnvironmentName,
   parsePackageName,
   VersionRef,
} from "../service/core/identity";
import { valueInPackageFolder } from "../service/core/compile_root";
import { packageToAnswer } from "../service/package/load_package";

type ApiPackage = components["schemas"]["Package"];
type PackageListEntry = components["schemas"]["PackageListEntry"];
type ApiPackageMaterializationSchedule =
   components["schemas"]["PackageMaterializationSchedule"];
type ApiModelEntities = components["schemas"]["ModelEntities"];
type ApiBuildPlan = components["schemas"]["BuildPlan"];
type ApiPackageServingState = components["schemas"]["PackageServingState"];
type ApiClassificationSummary = components["schemas"]["ClassificationSummary"];

/**
 * A reload's result: the package response, the serving state it moved to
 * (its new `servedRevision` and `sourceContentSha` among them), and which
 * path ran.
 */
type ReloadedPackage = {
   metadata: ApiPackage;
   operational: ReturnType<Package["getOperationalFields"]>;
   mode: PackageReloadMode;
   /** Each materialized item after the reload; undefined when there is none. */
   materializationSummary?: ApiPackage["materializationSummary"];
};

/** A reloaded copy's materialization summary, as its response carries it. */
function reloadedSummary(pkg: Package): {
   materializationSummary?: ApiPackage["materializationSummary"];
} {
   const summary = pkg.materialization().materializationSummary();
   return summary ? { materializationSummary: summary } : {};
}

/**
 * Which path a reload took. `recompiled` recompiles the tree already on disk and
 * leaves it alone; `reinstalled` re-fetches from the package's install location,
 * which overwrites on-disk edits. `unchanged` answers for a published version,
 * which is immutable: nothing is recompiled or re-fetched.
 */
type PackageReloadMode = "recompiled" | "reinstalled" | "unchanged";

/**
 * The environment's version rules, or a 503 naming it. A publish from a
 * location is always a version, so an environment with none bound (its row
 * not written yet, or its write failed) refuses it rather than installing in
 * place.
 */
function requireVersionRules<T>(
   environmentName: string,
   versions: T | null,
): T {
   if (!versions) throw new VersionRegistryUnboundError(environmentName);
   return versions;
}

/**
 * The refusal of a `PATCH …/packages/{pkg}` that names a new `location` for a
 * package with no versions (one an earlier release installed in place, or a
 * directory registered without a location). Installing new content from a
 * location is a publish, and a publish is always an immutable version, so the
 * PATCH no longer installs over the unversioned slot: 409
 * PACKAGE_NOT_VERSIONED, naming the publish that replaces it.
 */
function reinstallInPlaceRefused(packageName: string): PackageVersionError {
   return new PackageVersionError(
      "PACKAGE_NOT_VERSIONED",
      `Package ${packageName} has no published versions, and a PATCH no longer installs a new location over it in place. Publish the location as a version instead: give its publisher.json a semantic \`version\` and POST …/packages with {"name": "${packageName}", "location": "<location>"}. Its first publish replaces the unversioned package; to re-fetch the location it was installed from, reload it.`,
   );
}

/**
 * Say, on a `PATCH …/packages/{pkg}` to a package with published versions,
 * that the route is deprecated and what replaces it. It keeps working so that
 * callers which predate versions do not break. PackageController says it once
 * per such package (see warnedPackagePatch), so a caller that rebinds
 * routinely does not repeat it; a package with no versions has no replacement
 * route, so it is not warned. Every request is still counted in
 * `publisher_deprecated_usage_total`.
 */
function warnPackagePatchDeprecated(
   environmentName: string,
   packageName: string,
): void {
   // Counted per request in updatePackage, so not again here.
   noteDeprecated("package_patch", {
      count: 0,
      fields: { environmentName, packageName },
      vars: { packageName },
   });
}

/**
 * Mark a `PATCH …/packages/{pkg}` response deprecated (RFC 8594), linking the
 * version routes that replace it, as the `#(filter)` fields are marked.
 */
export function setPackagePatchDeprecationHeaders(res: HeaderSetter): void {
   setDeprecationHeaders(res, "package_patch");
}

/**
 * Whether a versioned publish's request is a host's placement: it carries a
 * `contractLocation`, a `manifestLocation` or a `bindingRecord`, which only
 * a host that already accepted the version sends.
 */
function isPlacement(fields: {
   manifestLocation: string | null | undefined;
   contractLocation: string | undefined;
   bindingRecord: BindingRecord | undefined;
}): boolean {
   return (
      fields.contractLocation !== undefined ||
      Boolean(fields.manifestLocation) ||
      fields.bindingRecord !== undefined
   );
}

/**
 * Whether a versioned publish loads its version as one already accepted
 * (docs/inputs.md, §5): a model file that does not compile is refused, with
 * its importers, and the rest serves. The caller sent `strict=false`, or sent
 * no `strict` on a placement. A publish with no `strict` that is not a
 * placement (a user's first publish) is strict, and a compile error fails it.
 */
function loadsAccepted(strict: boolean | undefined, placement: boolean) {
   return strict === undefined ? placement : !strict;
}

/**
 * A versioned publish's checks of its loaded tree, which its dry run runs
 * too: the publish rejections (400), then, when strict, inputs that fail
 * their binding check, with every finding (424). A warning never refuses.
 *
 * Strict is the request's `strict`; absent, the `strictPublish` setting for
 * a publish, and off for a placement (isPlacement): it places a version its
 * host already accepted, on a worker that may simply have no row for it yet,
 * so a drifted input degrades its sources there, and a file that does not
 * compile is refused alone, rather than refusing the whole version
 * (docs/inputs.md, §4, "Strict loads", and §5).
 */
function versionedPublishValidator(
   strict: boolean | undefined,
   placement: boolean,
): (pkg: Package) => string | undefined {
   return (pkg) => {
      const rejected = formatPublishRejections(pkg);
      if (rejected) return rejected;
      const findings = pkg.getInputFindings();
      if (
         findings.some((f) => f.severity === "error") &&
         (strict ?? (placement ? false : strictPublishDefault()))
      ) {
         throw new InputsRefusedError(findings.map(statusFinding));
      }
      return undefined;
   };
}

/**
 * The load's findings on a publish's or dry run's 200, in the caller's form
 * (docs/inputs.md, §4): a model file refused (`load-model-refused`,
 * `load-import-refused`), `load-nothing-servable`, each input's. Absent when
 * there are none.
 */
export function loadFindingsAnswer(pkg: Package): {
   inputFindings?: LoadFinding[];
} {
   const findings = pkg.getInputFindings();
   return findings.length > 0
      ? { inputFindings: findings.map(statusFinding) }
      : {};
}

export class PackageController {
   private environmentStore: PackageAdmin;
   private retrieval: RetrievalService;
   /** Packages with versions (`env/pkg`) already warned that their PATCH is deprecated, this run. */
   private warnedPackagePatch = new Set<string>();

   /**
    * `retrieval` is the composition root's one instance; a spec that builds a
    * controller alone gets a store-backed one.
    */
   constructor(environmentStore: PackageAdmin, retrieval: RetrievalService) {
      this.environmentStore = environmentStore;
      this.retrieval = retrieval;
   }

   public async listPackages(
      environmentName: string,
   ): Promise<PackageListEntry[]> {
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      return environment.packageEntries();
   }

   public async getPackage(
      environmentName: string,
      packageName: string,
      reload: boolean,
      versionId: VersionRef = VersionRef.LATEST,
      /**
       * A reload's input-contract requests (docs/inputs.md, §2): where the
       * version's host keeps its contract, and `strict`, the host's one-time
       * capture load of a version with no contract.
       */
      inputs: { strict?: boolean; contractLocation?: string } = {},
   ): Promise<ApiPackage> {
      let metadata: ApiPackage;
      let loaded: Package | undefined;
      let captured: ReturnType<Package["inputsAnswer"]> = {};
      if (!reload && (inputs.strict || inputs.contractLocation)) {
         throw new BadRequestError(
            "`strict` and `contractLocation` take effect only on a reload: add `reload=true`.",
         );
      }
      if (reload && (inputs.strict || inputs.contractLocation)) {
         const recorded = await this.reloadInputs(
            environmentName,
            packageName,
            versionId,
            inputs,
         );
         captured = recorded.answer;
         // The version resolved once, for the capture and the response: a
         // promotion between the two never mixes another version's metadata
         // with this one's contract.
         versionId = VersionRef.of(recorded.versionId);
      }
      if (reload) {
         const reloaded = await this.reloadPackage(
            environmentName,
            packageName,
            "rest",
            versionId,
         );
         // The reload's receipt rides its own response, so a caller needs no
         // second read that another reload could race.
         metadata = {
            ...reloaded.metadata,
            reloadMode: reloaded.mode,
            servedRevision: reloaded.operational.servedRevision,
            sourceContentSha: reloaded.operational.sourceContentSha,
            ...(reloaded.materializationSummary && {
               materializationSummary: reloaded.materializationSummary,
            }),
         };
      } else {
         const environment = await this.environmentStore.getEnvironment(
            parseEnvironmentName(environmentName),
            false,
         );
         const _package = await packageToAnswer(
            environment,
            parsePackageName(packageName),
            {
               versionId,
            },
         );
         loaded = _package;
         metadata = _package.getPackageMetadata();
         // A published version also carries the package's current `latest`.
         if (metadata.versionId) {
            metadata = await environment.describePackage(_package);
         }
      }

      return {
         ...metadata,
         ...captured,
         ...(await this.scheduleOf(
            environmentName,
            packageName,
            metadata,
            loaded,
         )),
      };
   }

   /**
    * The package's `materializationSchedule`: where this server's scheduler
    * holds the schedule it declares; nothing when it declares none. Why the
    * package disarms it is read from the package itself, which a sweep may
    * not have reached yet; the rest from the scheduler.
    */
   private async scheduleOf(
      environmentName: string,
      packageName: string,
      metadata: ApiPackage,
      loaded: Package | undefined,
   ): Promise<Pick<ApiPackage, "materializationSchedule">> {
      const cron = metadata.materialization?.schedule;
      if (!cron) return {};
      const disarmed = (
         reason: NonNullable<ApiPackageMaterializationSchedule["reason"]>,
      ) => ({
         materializationSchedule: {
            cron,
            state: "disarmed" as const,
            reason,
            failureStreak: 0,
         },
      });
      const scheduler = this.environmentStore.materializationScheduler?.();
      if (!scheduler) return disarmed("scheduler_off");
      const versionId = metadata.versionId ?? undefined;
      let reason;
      try {
         const pkg =
            loaded ??
            (await this.loadedPackage(
               environmentName,
               packageName,
               versionId ? VersionRef.of(versionId) : VersionRef.LATEST,
            ));
         reason = pkg.materialization().scheduleDisarmedReason();
      } catch {
         // Unread: the scheduler's own view answers.
         reason = undefined;
      }
      const target = {
         environmentName,
         packageName,
         ...(versionId ? { versionId } : {}),
      };
      // A host's binding or an invalid policy is read fresh from the
      // package. Which version is `latest` is the sweep's: what it recorded
      // answers before the status snapshot's read, which may lag a move.
      if (reason && reason !== "not_latest") return disarmed(reason);
      const recorded = scheduler.recordedSchedule(target, cron);
      if (recorded) return { materializationSchedule: recorded };
      if (reason) return disarmed(reason);
      return {
         materializationSchedule: scheduler.scheduleStatus(target, cron),
      };
   }

   /**
    * A reload's input-contract requests, for a published version only:
    * record the `contractLocation` its host names, and run the host's capture
    * load (`strict=true`) of a version with no contract, whose answer
    * returns the contract it captured.
    */
   private async reloadInputs(
      environmentName: string,
      packageName: string,
      versionId: VersionRef,
      inputs: { strict?: boolean; contractLocation?: string },
   ): Promise<{
      answer: ReturnType<Package["inputsAnswer"]>;
      versionId: string;
   }> {
      // Each records something for the version: a write, refused on a
      // frozen server as a publish is.
      await assertEnvironmentWritable(
         this.environmentStore,
         environmentName,
         "recording a version's input contract",
      );
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const versions = environment.getVersionService();
      const version = versions
         ? await versions.resolve(packageName, versionId.requested())
         : null;
      if (!version) {
         throw new BadRequestError(
            "`strict` and `contractLocation` apply only to a published version.",
         );
      }
      // The version resolved above, not `latest` again: a promotion between
      // the two reads would capture another version under this one's id.
      // Recorded, captured and (on a failed capture) restored under the
      // version's lock (Environment.reloadVersionInputs).
      return {
         answer: await withCompileReason("capture", () =>
            environment.reloadVersionInputs(packageName, version, inputs),
         ),
         versionId: version.versionId,
      };
   }

   private environment(environmentName: string) {
      return this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
   }

   /** The loaded package `versionId` names, for a sub-resource read. */
   private loadedPackage(
      environmentName: string,
      packageName: string,
      versionId: VersionRef = VersionRef.LATEST,
   ) {
      return loadedPackage(
         this.environmentStore,
         environmentName,
         packageName,
         versionId,
      );
   }

   /**
    * `GET …/status`: how this server holds the package (or the named version)
    * right now. Never loads it.
    */
   public async getPackageServingState(
      environmentName: string,
      packageName: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ApiPackageServingState> {
      const environment = await this.environment(environmentName);
      return environment.describeServingState(packageName, versionId);
   }

   /**
    * `GET …/entities`: the package's surface, as `GET …/models/{path}` shows
    * it, or with `includeHiddenFilesAndSources` every file and source, for a
    * host that indexes them.
    */
   public async getPackageEntities(
      environmentName: string,
      packageName: string,
      versionId: VersionRef = VersionRef.LATEST,
      includeHiddenFilesAndSources = false,
   ): Promise<ApiModelEntities[]> {
      const pkg = await this.loadedPackage(
         environmentName,
         packageName,
         versionId,
      );
      return includeHiddenFilesAndSources
         ? [...(pkg.getEntities() ?? [])]
         : pkg.getSurfaceEntities();
   }

   /**
    * `GET …/build-plan`: the persist build plan of the load; an empty plan
    * when the package declares no persist source, and 503 when the plan could
    * not be derived at load.
    */
   public async getPackageBuildPlan(
      environmentName: string,
      packageName: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ApiBuildPlan> {
      const pkg = await this.loadedPackage(
         environmentName,
         packageName,
         versionId,
      );
      // A connection edit re-derives the plan; never hand out the old one.
      await pkg.whenBuildPlanCurrent();
      // Nor one that refuses a source for a container created since: a host
      // instructs its builds from this plan, so it could never build it.
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      // Bounded: past BUILD_PLAN_REFRESH_WAIT_MS, a 503 with Retry-After,
      // as for a connection edit's re-derivation.
      await environment.replanIfContainersAppeared(pkg, { bounded: true });
      if (pkg.isBuildPlanUnavailable()) {
         throw new BuildPlanUnavailableError(
            `The build plan of package ${packageName} could not be derived (at load, or after a connection change); the package's warnings say why. ` +
               (pkg.getVersionId?.() !== undefined
                  ? "A connection edit that fixes the cause derives it again; for any other cause, publish a new version. "
                  : "Reload the package to derive it again. ") +
               "Retrying the read does not.",
         );
      }
      return valueInPackageFolder(pkg.getBuildPlan(), pkg.getPackagePath());
   }

   /**
    * `GET …/classification`: each published entry point's `#(carries)` and
    * field count by class; `sources` is empty when nothing published is
    * classified.
    */
   public async getPackageClassification(
      environmentName: string,
      packageName: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ApiClassificationSummary> {
      const pkg = await this.loadedPackage(
         environmentName,
         packageName,
         versionId,
      );
      return pkg.getClassificationSummary() ?? { sources: [] };
   }

   /** `GET …/embedding-index`: the state of the package's semantic index. */
   public async getPackageEmbeddingIndex(
      environmentName: string,
      packageName: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<components["schemas"]["PackageEmbeddingIndex"]> {
      // The version named, so an unknown one is a 404 and a pinned read
      // describes that version's index, not latest's.
      const pkg = await this.loadedPackage(
         environmentName,
         packageName,
         versionId,
      );
      return this.retrieval.status(environmentName, packageName, pkg);
   }

   /**
    * Reload a package and report which path ran: a reinstall overwrites
    * on-disk edits and a recompile does not, so a caller surfacing the
    * reload must be able to say which happened.
    */
   public async reloadPackage(
      environmentName: string,
      packageName: string,
      trigger: ReloadTrigger = "rest",
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ReloadedPackage> {
      try {
         const reloaded = await withCompileReason("reload", () =>
            this.reloadPackageFrom(environmentName, packageName, versionId),
         );
         // A reload whose deadline passed after its work, uncommitted (a
         // published version's, answered as it is), is answered as timed
         // out by its wrapper: counted as failed, not as a success.
         throwIfLoadAborted();
         recordPackageReload(trigger, "success");
         return reloaded;
      } catch (error) {
         // A reload its client went away from did not fail.
         recordPackageReload(
            trigger,
            loadCancelledByClient() ? "cancelled" : "failed",
         );
         throw error;
      }
   }

   private async reloadPackageFrom(
      environmentName: string,
      packageName: string,
      versionId: VersionRef = VersionRef.LATEST,
   ): Promise<ReloadedPackage> {
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );

      // The version named is resolved first: a package with none has no
      // version to name (404), and a malformed one is a 400. A published
      // version is immutable, so it has nothing to reload: its inputs are
      // checked for drift (docs/inputs.md, §4), and it is answered as it is.
      const versions = environment.getVersionService();
      if (
         versions &&
         (await versions.resolve(packageName, versionId.requested()))
      ) {
         const version = await packageToAnswer(
            environment,
            parsePackageName(packageName),
            {
               versionId,
            },
         );
         // Never its contract or its schemas: a new column needs a new version.
         const id = version.getVersionId();
         const checked =
            id === undefined
               ? version
               : await waitUnlessAborted(
                    undefined,
                    environment.recheckVersion(packageName, id, "reload"),
                    () => undefined,
                 );
         return {
            metadata: await environment.describePackage(checked),
            operational: checked.getOperationalFields(),
            mode: "unchanged",
            ...reloadedSummary(checked),
         };
      }

      // Read the location from cached metadata without triggering a reload.
      // With a location, reinstall so download-then-load is atomic;
      // otherwise reload the on-disk tree in place.
      let resident: ApiPackage | undefined;
      let deletionsWhenRead: number | undefined;
      try {
         // A package not loaded yet is loaded first, as a load of its own
         // with its own deadline: it commits that load, never the reload's,
         // so the reload that follows stays under the request's deadline
         // and its disconnect. The request stops waiting if it is cancelled.
         const cached =
            environment.peekPackage(packageName) ??
            (await waitUnlessAborted(
               undefined,
               outsideAnyLoad(() =>
                  withPackageLoadDeadline(
                     packageName,
                     () =>
                        packageToAnswer(
                           environment,
                           parsePackageName(packageName),
                        ),
                     { startedAt: performance.now() },
                  ),
               ),
               () => undefined,
            ));
         resident = cached.getPackageMetadata();
         // Read with the package, nothing awaited between: a delete from
         // here on, a package registered again under the name included,
         // refuses the reinstall.
         if (resident.location) {
            deletionsWhenRead = environment.packageDeletionCount(packageName);
         }
      } catch {
         // A cancelled request stops here; otherwise the package was not
         // loaded before, so there is nothing to reinstall from.
         throwIfLoadAborted();
      }
      const location = resident?.location;
      if (resident && location) {
         // Re-apply only what the orchestrator set (location and manifest),
         // else the package serves live until the next drift check. All else
         // is the new tree's to declare, and a reload stays fail-safe rather
         // than enforcing publish-time checks.
         const reinstalled = await environment.installPackage(
            packageName,
            (stagingPath) =>
               this.downloadInto(
                  environmentName,
                  packageName,
                  location,
                  stagingPath,
               ),
            // The manifest is the served copy's when the swap takes the
            // lock, not the one read above with none, which a PATCH since
            // may have changed.
            { update: { location }, reload: true, deletionsWhenRead },
         );
         return {
            metadata: reinstalled.getPackageMetadata(),
            operational: reinstalled.getOperationalFields(),
            mode: "reinstalled",
            ...reloadedSummary(reinstalled),
         };
      }
      // An explicit reload reads its tables' columns as the warehouse holds
      // them now; a watch-mode reload keeps the cached ones.
      const _package = await environment.getPackage(
         parsePackageName(packageName),
         true,
         { refreshSchemas: true },
      );
      return {
         metadata: _package.getPackageMetadata(),
         operational: _package.getOperationalFields(),
         mode: "recompiled",
         ...reloadedSummary(_package),
      };
   }

   /**
    * `POST …/packages?dryRun=true`: what a publish of the tree at `location`
    * would answer, with nothing installed. A 200 is the package as it would
    * load, with the `location` it came from, the `versionId` it would
    * publish as, and its build plan, serve verdicts and materialization
    * summary. It carries no `latestVersion` or
    * `status`: those describe the package being served, which a dry run does
    * not change. Refused on a frozen server like a publish, since it still
    * downloads and loads the caller's content.
    */
   async dryRunPackage(
      environmentName: string,
      body: ApiPackage,
      /** As a publish's `strict`; the `strictPublish` setting when absent. */
      strict?: boolean,
   ): Promise<ApiPackage> {
      await assertEnvironmentWritable(
         this.environmentStore,
         environmentName,
         "publishing a package",
      );
      if (!body.name) {
         throw new BadRequestError("Package name is required");
      }
      const bodyLocation: unknown = body.location;
      if (typeof bodyLocation !== "string" || bodyLocation.length === 0) {
         throw new BadRequestError(
            "A dry run needs `location`: the tree it loads.",
         );
      }
      const packageName = body.name;
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      requireVersionRules(environmentName, environment.getVersionService());
      // The request's own fields, refused as a versioned publish refuses them.
      const { manifestLocation, contractLocation, bindingRecord } =
         versionedPublishFields(body);
      // A host's contract, loaded with as the publish would (docs/inputs.md,
      // §2): a location with nothing usable there fails the dry run as it
      // fails the publish, and one this release cannot decode, in part or
      // whole, compiles that part live, with a warning.
      // A host's placement naming its manifest and no contract captures
      // none, as the publish does not (a worker never infers a host's
      // contract).
      const placement = isPlacement({
         manifestLocation,
         contractLocation,
         bindingRecord,
      });
      const contractInputs = contractLocation
         ? contractLoadInputs(
              await environment.readContractLocationFor(contractLocation),
           )
         : manifestLocation
           ? { capture: false as const }
           : undefined;
      // An accepted version's load refuses a file that does not compile, as
      // the publish's does (docs/inputs.md, §5).
      const loadInputs = loadsAccepted(strict, placement)
         ? { ...contractInputs, refuseFailedModels: true }
         : contractInputs;
      const started = performance.now();
      let outcome: PackageDryRunOutcome = "loaded";
      try {
         return await environment.dryRunInstall(
            packageName,
            (stagingPath) =>
               this.downloadInto(
                  environmentName,
                  packageName,
                  bodyLocation,
                  stagingPath,
               ),
            {
               // The publish's own checks, a strict one's included, over the
               // staged copy with the binding record applied first, as a
               // publish applies it before its checks: a record the publish
               // would refuse (an unknown handle, a binding-target change)
               // fails the dry run, and one that refuses every source fails
               // a strict one. The staged copy is never served, and the
               // environment's applied generation is untouched.
               validate: (loaded) => {
                  // A copy with no contract holds no handle a record can
                  // name: the publish passes the record over, and so does
                  // its dry run.
                  if (
                     bindingRecord &&
                     loaded.getInputContract() !== undefined
                  ) {
                     const at = new Date();
                     loaded.applyRecordedVerdicts(
                        recordVerdicts(
                           bindingRecord,
                           loaded.getInputContract(),
                           at,
                        ),
                        at,
                     );
                  }
                  return versionedPublishValidator(strict, placement)(loaded);
               },
               // A versioned publish refuses a tree with no valid version.
               readVersion: true,
               ...(loadInputs ? { inputs: loadInputs } : {}),
               describe: async (pkg, versionId) => {
                  // What a publish would build and serve: the
                  // verdicts, views checked, and the plan they come from.
                  const mz = pkg.materialization();
                  const serveVerdicts = await mz.previewServeVerdicts();
                  // The one plan, stored entries and extracts alike, also
                  // when extracts are all it stores. Its extracts still
                  // being planned throws BuildPlanRefreshingError, to
                  // retry. A plan that could not be derived answers no
                  // plan, never the extracts alone as if they were the
                  // whole.
                  const plan = pkg.isBuildPlanUnavailable()
                     ? undefined
                     : pkg.getBuildPlan();
                  const buildPlan = plan && plansAnyTable(plan) && plan;
                  // Each item as a publish would leave it, over the same
                  // verdicts: the staged copy binds nothing, so none reads
                  // as built or served from a table.
                  const materializationSummary = mz.materializationSummary(
                     undefined,
                     serveVerdicts,
                  );
                  return {
                     ...pkg.getPackageMetadata(),
                     location: redactLocation(bodyLocation, {
                        recorded: true,
                     }),
                     ...(versionId !== undefined && { versionId }),
                     ...valueInPackageFolder(
                        {
                           ...(buildPlan && { buildPlan }),
                           ...(serveVerdicts.length > 0 && { serveVerdicts }),
                        },
                        pkg.getPackagePath(),
                     ),
                     ...(materializationSummary && { materializationSummary }),
                     ...pkg.inputsAnswer(),
                     ...loadFindingsAnswer(pkg),
                  };
               },
            },
         );
      } catch (error) {
         outcome = dryRunOutcome(error);
         throw error;
      } finally {
         recordPackageDryRun(outcome, performance.now() - started);
         logger.info("Package dry run", {
            environmentName,
            packageName,
            outcome,
            durationMs: Math.round(performance.now() - started),
         });
      }
   }

   async addPackage(
      environmentName: string,
      body: ApiPackage,
      /** A strict load (docs/inputs.md, §4); the `strictPublish` setting when absent. */
      strict?: boolean,
   ) {
      await assertEnvironmentWritable(
         this.environmentStore,
         environmentName,
         "adding a package",
      );
      if (!body.name) {
         throw new BadRequestError("Package name is required");
      }
      const packageName = body.name;
      // Before the case check, which folds the name: a name that is not a
      // string answers 400, not a TypeError.
      assertSafePackageName(packageName);
      // A manifest the request names would be bound (an install applies it
      // under its lock, past the guard updatePackage applies), so it is
      // refused before anything is downloaded. A reload re-applies the
      // manifest the package already names, which binds nothing under
      // simulation and so is not refused.
      if (body.manifestLocation) {
         refuseUnderSimulation("publishing a package with a manifestLocation");
      }
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      // A name that differs only in case from a package the environment
      // holds is refused before anything is downloaded (SD-A6). A first
      // versioned publish checks again under the package's lock.
      await environment.assertNoPackageCaseConflict(packageName);
      const versions = environment.getVersionService();
      // Published versions are immutable, so a package that has them is not
      // replaced by registering a directory under its name.
      if (
         !body.location &&
         versions &&
         (await versions.isVersioned(packageName))
      ) {
         throw new PackageVersionError(
            "PACKAGE_IS_VERSIONED",
            `Package ${packageName} has published versions, which are immutable; publish a new version instead of replacing it.`,
         );
      }
      // Strict at publish: the author is in the loop here, so reject a bad
      // explores with an actionable 400 instead of silently serving a hidden
      // surface. (At startup/reload we fail safe and only warn — see
      // Package.loadViaWorker.) The rollback differs by path so a rejected
      // publish never destroys user content:
      //   - location: a published version. Its tree was downloaded into a
      //     fresh folder and the checks run before it is recorded, so a
      //     failure removes only that download.
      //   - no-location: addPackage registers a *pre-existing* user
      //     directory. The checks run on the loaded package before it is
      //     served, so a refusal never serves it and never touches the files.
      let result;
      try {
         if (body.location) {
            const bodyLocation: unknown = body.location;
            if (typeof bodyLocation !== "string") {
               throw new BadRequestError("`location` must be a string.");
            }
            const download = (stagingPath: string) =>
               this.downloadInto(
                  environmentName,
                  packageName,
                  bodyLocation,
                  stagingPath,
               );
            // The tree is published as the immutable version its
            // publisher.json declares, and one that declares none is refused
            // (400). Never installed in place: an environment whose version
            // rules are not bound refuses it (503).
            return await withCompileReason("publish", () =>
               this.publishVersion(
                  requireVersionRules(environmentName, versions),
                  packageName,
                  download,
                  bodyLocation,
                  body,
                  strict,
               ),
            );
         } else {
            result = await withCompileReason("publish", () =>
               environment.addPackage(packageName, {
                  refreshSchemas: true,
                  validate: (pkg) => formatPublishRejections(pkg),
               }),
            );
         }
      } catch (error) {
         // A 5xx is an operator's problem the caller may never show one, so
         // record it for /status with the same message the response carries.
         // A 4xx is the package's own content and is not recorded. Nor is an
         // admission refusal: it answers this request, and recorded it would
         // read as a load failure until this server next loaded the package.
         const answered = internalErrorToHttpError(error as Error, {
            log: false,
         });
         // Nor is a publish its client left: nothing failed, and recorded it
         // would hold strict readiness at 503 until the package next loads.
         if (
            answered.status >= 500 &&
            !(error instanceof PackageAdmissionRefusedError) &&
            !loadCancelledByClient()
         ) {
            environment.recordPackageAddFailure(
               packageName,
               answered.json.message,
            );
         }
         throw error;
      }

      // Should never happen; fail loudly rather than skip validation below.
      if (!result) {
         throw new Error(`Failed to create package ${packageName}`);
      }

      return result;
   }

   /**
    * Publish the downloaded tree as the version its publisher.json declares:
    * the request carries no version. The request's own fields are checked
    * before anything is downloaded.
    */
   private async publishVersion(
      versions: VersionService<Package>,
      packageName: string,
      download: (stagingPath: string) => Promise<PackageFetched | void>,
      location: string,
      body: ApiPackage,
      /** The request's `strict`; the `strictPublish` setting when absent, read only when it matters. */
      strict: boolean | undefined,
   ): Promise<Package> {
      const {
         manifestLocation,
         manifestPreread,
         contractLocation,
         bindingRecord,
      } = versionedPublishFields(body);
      const placement = isPlacement({
         manifestLocation,
         contractLocation,
         bindingRecord,
      });
      const published = await versions.publish(packageName, download, {
         sourceLocation: location,
         manifestLocation,
         manifestPreread,
         ...(contractLocation ? { contractLocation } : {}),
         ...(bindingRecord ? { bindingRecord } : {}),
         description: body.description ?? undefined,
         promotion: getVersionPromotionMode(),
         validate: versionedPublishValidator(strict, placement),
         refreshSchemas: true,
         ...(loadsAccepted(strict, placement) ? { accepted: true } : {}),
      });
      return published.loaded;
   }

   public async deletePackage(environmentName: string, packageName: string) {
      await assertEnvironmentWritable(
         this.environmentStore,
         environmentName,
         "deleting a package",
      );
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      // The rows are removed by the environment, under the package's lock
      // (see Environment.deletePackage): a versioned package's first, an
      // unversioned one's after it is unloaded, as before.
      let recordsRemoved = false;
      const result = await environment.deletePackage(packageName, {
         removeRecords: async () => {
            const deleted =
               await this.environmentStore.deletePackageFromDatabase(
                  environmentName,
                  packageName,
               );
            recordsRemoved = true;
            return deleted;
         },
      });
      if (!recordsRemoved) {
         await this.environmentStore.deletePackageFromDatabase(
            environmentName,
            packageName,
         );
      }

      return result;
   }

   public async updatePackage(
      environmentName: string,
      packageName: string,
      body: ApiPackage,
   ) {
      // Deprecated, and kept working for callers that predate versions: count
      // every request, whatever it answers.
      recordDeprecatedUsage("package_patch");
      // A PATCH never renames: the manifest keeps the package's name, and
      // the copy is found by the name it was registered under (SD-A6).
      if (body.name && body.name !== packageName) {
         throw new BadRequestError(
            `A PATCH cannot rename package ${packageName}: \`name\` must be ${packageName} or absent. ` +
               `To rename a package, publish it under the new name and delete the old one.`,
         );
      }
      await assertEnvironmentWritable(
         this.environmentStore,
         environmentName,
         "updating a package",
      );
      // Before any field applies: a versioned package's description would
      // otherwise be written ahead of the refused bind.
      if (body.manifestLocation) {
         refuseUnderSimulation("binding a package's manifest");
      }
      const environment = await this.environmentStore.getEnvironment(
         parseEnvironmentName(environmentName),
         false,
      );
      const versions = environment.getVersionService();
      if (versions && (await versions.isVersioned(packageName))) {
         // Warned once per package, and only for a package with published
         // versions: those have a replacement to name, and recording only a
         // package that exists keeps a caller from growing the set with names.
         const warnKey = `${environmentName}/${packageName}`;
         if (!this.warnedPackagePatch.has(warnKey)) {
            this.warnedPackagePatch.add(warnKey);
            warnPackagePatchDeprecated(environmentName, packageName);
         }
         return this.updateVersionedPackage(
            environment,
            versions,
            packageName,
            body,
         );
      }
      // An https manifest the server reads through its guarded fetch binds to a
      // version, never to a package with none: that read is made for a request
      // naming the location, and a package's own content may not name one.
      // Refused before the package is loaded, so a refused request loads nothing.
      if (
         typeof body.manifestLocation === "string" &&
         isGuardedHttpsManifest(body.manifestLocation)
      ) {
         throw new BadRequestError(
            "an https manifestLocation binds only to a published version: publish a version and bind it there, or leave manifestLocation out of this request to change the other fields (a read of the package returns the one its publisher.json names, so a whole-object echo carries it)",
         );
      }
      // A `location` equal to the installed one is a metadata update (e.g. an
      // orchestrator's rebind after a materialization build), not a
      // reinstall: content does not change under one URI. To re-fetch, reload.
      // Any other location is refused. A non-string location (null) names
      // nothing to fetch.
      //
      // Decide against the copy resident once nothing is loading: mid-install
      // the resident copy is about to be replaced, so deciding against it
      // could take an in-flight install of the same location for a new one.
      // A package not resident here (after a restart, say) is loaded first,
      // whatever else the PATCH carries (a guarded https manifest is refused
      // above, before anything loads), so it is judged by the location it
      // records and the update below finds it; a name that is no package
      // answers 404 rather than being installed.
      await environment.awaitPackageLoads(packageName);
      const target =
         environment.peekPackage(packageName) ??
         (await packageToAnswer(environment, parsePackageName(packageName)));
      if (
         typeof body.location === "string" &&
         body.location !== "" &&
         !sameLocation(body.location, target.getPackageMetadata().location)
      ) {
         throw reinstallInPlaceRefused(packageName);
      }
      // The manifest goes through the same edge as a version's: validated, and
      // stored, logged and answered in its redacted form.
      // A client that echoes the package back sends the location it stores,
      // which a relative one from before the refusal (see isManifestLocation)
      // is: nothing rebinds, so it is neither refused nor stored again.
      const echoed =
         typeof body.manifestLocation === "string" &&
         body.manifestLocation ===
            target.getPackageMetadata().manifestLocation &&
         !isManifestLocation(body.manifestLocation);
      const { location } = echoed
         ? { location: undefined }
         : versionManifestRequest(body.manifestLocation);
      const { manifestLocation: _echoed, ...unechoed } = body;
      const applied = echoed
         ? unechoed
         : location === undefined
           ? body
           : { ...body, manifestLocation: location };
      // A change a reload would discard is refused (see admitPatch), judged
      // under the package lock against the metadata the update applies to.
      return environment.updatePackage(packageName, applied, {
         admit: (change, resident) => admitPatch(packageName, change, resident),
      });
   }

   /**
    * PATCH on a package that has published versions. Deprecated: a version's
    * content is immutable, so the only changes kept are the ones that are not
    * content, for callers that rebind through this route: `manifestLocation`
    * (a URI is bound to the package's `latest` version, as
    * `PUT .../versions/{latest}/manifest` would bind it; a null leaves the
    * binding as it is) and the package's `description`.
    *
    * A body that echoes the package back is accepted, because clients send
    * whole objects: read-only fields and unset ones are ignored, and every
    * other field may carry the value latest has now (see changedFields). Only
    * a value that would change latest's content is refused, with 409
    * PACKAGE_IS_VERSIONED.
    */
   private async updateVersionedPackage(
      environment: Environment,
      versions: VersionService<Package>,
      packageName: string,
      body: ApiPackage,
   ): Promise<ApiPackage> {
      const fields = body as Record<string, unknown>;
      if (
         fields.description !== undefined &&
         fields.description !== null &&
         typeof fields.description !== "string"
      ) {
         throw new BadRequestError("`description` must be a string.");
      }
      const manifest = versionManifestRequest(fields.manifestLocation);
      // `latest` is resolved, judged and bound under the package's lock,
      // which a move of `latest` (setLatest) takes too, so such a move
      // cannot land while the PATCH runs. A further version's publish that
      // promotes itself to `latest` holds only its own version lock, so it
      // is not ordered against the PATCH.
      return environment.withPackageLock(packageName, () =>
         this.updateLatestVersionLocked(
            environment,
            versions,
            packageName,
            fields,
            manifest,
         ),
      );
   }

   /** {@link updateVersionedPackage}, holding the package's lock. */
   private async updateLatestVersionLocked(
      environment: Environment,
      versions: VersionService<Package>,
      packageName: string,
      fields: Record<string, unknown>,
      manifest: ManifestRequest,
   ): Promise<ApiPackage> {
      const latest = await versions.latestOf(packageName);
      const refuse = (why: string) =>
         new PackageVersionError(
            "PACKAGE_IS_VERSIONED",
            `Package ${packageName} has published versions, which are immutable: ${why} Publish a new version to change its content, and rebind a version's manifest with PUT .../versions/{version}/manifest.`,
         );
      if (latest === null) {
         throw refuse("it has no latest version to apply this to.");
      }
      const version = await versions.getVersion(packageName, latest);
      const current = (await environment.describePackage(
         await packageToAnswer(environment, parsePackageName(packageName), {
            versionId: VersionRef.parse(latest),
         }),
      )) as Record<string, unknown>;
      const changed = changedFields(
         fields,
         current,
         packageName,
         version.sourceLocation,
      );
      if (changed.length > 0) {
         throw refuse(`this request changes ${changed.join(", ")}.`);
      }

      // A description is the package's own once a request sets one; one that
      // only echoes what the package reads as now is not set, so a package
      // with none goes on reading as its latest version's.
      if (
         typeof fields.description === "string" &&
         fields.description !== "" &&
         fields.description !== current.description
      ) {
         await versions.setPackageDescription(packageName, fields.description);
      }
      // Only a manifest URI rebinds. A null or empty one is unset, as every
      // other field a client sends back unset is, and as it is on a publish:
      // a generated client serializes a field it was never given as null,
      // which would otherwise turn latest back to serving live. Clearing a
      // binding is PUT .../versions/{version}/manifest's.
      // A client that echoes the package back sends the location it was
      // given. One the server reads through its guarded fetch cannot be read
      // again as it was (a signed link's recorded form has lost its signature),
      // so naming it again with no credential is no change to the binding, as
      // every other field sent back unchanged is no change. Any other location
      // binds again, as on PUT.
      const repeatsRecorded =
         !manifest.preread &&
         typeof manifest.location === "string" &&
         manifest.location === version.manifestPath &&
         isGuardedHttpsManifest(manifest.location);
      const loaded =
         manifest.location && !repeatsRecorded
            ? await withCompileReason("bind", () =>
                 versions.setManifest(
                    packageName,
                    latest,
                    manifest.location as string,
                    undefined,
                    undefined,
                    manifest.preread,
                 ),
              )
            : await packageToAnswer(
                 environment,
                 parsePackageName(packageName),
                 { versionId: VersionRef.parse(latest) },
              );
      return environment.describePackage(loaded);
   }

   /**
    * Run the right downloader for the location into `targetPath`, a staging
    * dir, so the long download does not hold the per-package mutex.
    */
   private async downloadInto(
      environmentName: string,
      packageName: string,
      packageLocation: string,
      targetPath: string,
   ) {
      return this.environmentStore.downloadPackageInto(
         environmentName,
         packageName,
         packageLocation,
         targetPath,
      );
   }
}

/**
 * How a failed dry run ended. Classified without logging: the route logs the
 * error once when it answers.
 */
function dryRunOutcome(error: unknown): PackageDryRunOutcome {
   if (error instanceof DryRunCapacityError) {
      return "at_capacity";
   }
   if (error instanceof PackageAdmissionRefusedError) {
      return "backpressure";
   }
   return internalErrorToHttpError(error as Error, { log: false }).status < 500
      ? "refused"
      : "failed";
}

/**
 * The request fields a versioned publish checks before it downloads anything:
 * a `description` that is not a string, or a `manifestLocation` that names no
 * manifest, is a 400.
 */
function versionedPublishFields(body: ApiPackage): {
   manifestLocation: string | null | undefined;
   manifestPreread: ManifestPreread | undefined;
   contractLocation: string | undefined;
   bindingRecord: BindingRecord | undefined;
} {
   const fields = body as Record<string, unknown>;
   if (
      fields.description !== undefined &&
      fields.description !== null &&
      typeof fields.description !== "string"
   ) {
      throw new BadRequestError("`description` must be a string.");
   }
   const { location, preread } = versionManifestRequest(
      fields.manifestLocation,
   );
   return {
      manifestLocation: location,
      manifestPreread: preread,
      contractLocation: requestContractLocation(
         fields.contractLocation,
         fields.contractHash,
      ),
      // The version's binding record, with its generation (docs/inputs.md,
      // §3, I16), applied to the copy the placement serves.
      bindingRecord:
         fields.bindingRecord === undefined
            ? undefined
            : parseBindingRecord(fields.bindingRecord, "`bindingRecord`"),
   };
}
